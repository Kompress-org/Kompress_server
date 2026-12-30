//! Compile only explicit previews and reviewed snapshots. Typst sees a fresh,
//! read-only input directory, the selected fonts and its own runtime libraries.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use common::proto::kompress::document_data::{
    DocumentPdf, RenderDocumentPreviewRequest, render_document_preview_request::Source,
};
use common::text_pdf::{Orientation, Paper, TextPdfLayout};
use tokio::process::Command;
use tokio::sync::{OnceCell, Semaphore};
use tokio::time::timeout;
use tonic::Status;

const MAX_DATA: usize = 16 * 1024 * 1024;
const MAX_PDF: usize = 32 * 1024 * 1024;
static SLOTS: Semaphore = Semaphore::const_new(2);
static RUNTIME: OnceCell<Runtime> = OnceCell::const_new();

struct Runtime {
    typst: PathBuf,
    sandbox: PathBuf,
    limits: PathBuf,
    fonts: Vec<(PathBuf, PathBuf)>,
    libraries: Vec<PathBuf>,
    version: String,
}

fn workspace() -> Result<tempfile::TempDir, Status> {
    let mut directory = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        directory.permissions(std::fs::Permissions::from_mode(0o700));
    }
    directory.tempdir().map_err(crate::error::internal)
}

fn executable(bundle: &Path, name: &str) -> Result<PathBuf, Status> {
    let path = std::env::var_os("PATH").unwrap_or_default();
    std::iter::once(bundle.join(name))
        .chain(std::env::split_paths(&path).filter(|dir| dir.is_absolute()).map(|dir| dir.join(name)))
        .find(|file| file.is_file())
        .and_then(|file| file.canonicalize().ok())
        .ok_or_else(|| Status::unavailable(format!("Missing document renderer tool: {name}")))
}

impl Runtime {
    async fn load() -> Result<Self, Status> {
        if !cfg!(target_os = "linux") {
            return Err(Status::unavailable("Document PDF rendering requires a Linux server"));
        }
        let exe = std::env::current_exe().map_err(crate::error::internal)?;
        let bundle = exe.parent().ok_or_else(|| Status::unavailable("No server directory"))?
            .join("../libexec/kompress-documents");
        let typst = match std::env::var_os("KOMPRESS_TYPST") {
            Some(path) => PathBuf::from(path).canonicalize()
                .map_err(|_| Status::unavailable("KOMPRESS_TYPST must point to a Typst executable"))?,
            None => executable(&bundle, "typst")?,
        };
        let fonts = std::env::var_os("KOMPRESS_DOCUMENT_FONTS").map(PathBuf::from)
            .or_else(|| [bundle.join("fonts"), PathBuf::from("/usr/share/fonts/truetype/dejavu")]
                .into_iter().find(|dir| dir.is_dir()))
            .filter(|dir| dir.join("DejaVuSansMono.ttf").is_file() && dir.join("DejaVuSans.ttf").is_file())
            .ok_or_else(|| Status::unavailable("Set KOMPRESS_DOCUMENT_FONTS to the DejaVu font directory"))?;
        // A font can be a symlink outside the fonts directory in a Nix package.
        let mut files = Vec::new();
        for entry in std::fs::read_dir(fonts).map_err(crate::error::internal)? {
            let entry = entry.map_err(crate::error::internal)?;
            let path = entry.path();
            if path.is_file() && path.extension().is_some_and(|ext| ext == "ttf" || ext == "otf") {
                let font = path.canonicalize().map_err(crate::error::internal)?;
                files.push((font, Path::new("/fonts").join(entry.file_name())));
            }
        }
        // Only inspect the administrator's installed compiler, never a request path.
        // Mount the loader and each library separately, including on NixOS.
        let deps = timeout(Duration::from_secs(5), Command::new(executable(&bundle, "ldd")?)
            .env_clear().env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .arg(&typst).kill_on_drop(true).output()).await
            .map_err(|_| Status::deadline_exceeded("Typst runtime discovery timed out"))?
            .map_err(crate::error::internal)?;
        let libraries = String::from_utf8_lossy(&deps.stdout).split_whitespace()
            .map(Path::new).filter(|p| p.is_absolute() && p.is_file()).map(Path::to_owned)
            .collect::<std::collections::BTreeSet<_>>().into_iter().collect();
        let mut runtime = Self {
            typst, fonts: files, libraries, version: String::new(),
            sandbox: executable(&bundle, "bwrap")?,
            limits: executable(&bundle, "prlimit")?,
        };
        let work = workspace()?;
        let version = runtime.run(work.path(), "0", &["--version"]).await?;
        runtime.version = String::from_utf8_lossy(&version).trim().to_owned();
        if !runtime.version.starts_with("typst ") {
            return Err(Status::unavailable("Invalid Typst compiler"));
        }
        Ok(runtime)
    }

    async fn run(&self, work: &Path, epoch: &str, args: &[&str]) -> Result<Vec<u8>, Status> {
        use std::io::{Read, Seek};
        let mut stdout = tempfile::tempfile().map_err(crate::error::internal)?;
        let mut stderr = tempfile::tempfile().map_err(crate::error::internal)?;
        let mut command = Command::new(&self.limits);
        command.env_clear()
            .args(["--as=1610612736", "--cpu=12", "--fsize=33554432", "--core=0", "--"])
            .arg(&self.sandbox)
            .args(["--unshare-all", "--die-with-parent", "--new-session", "--cap-drop", "ALL",
                "--setenv", "RAYON_NUM_THREADS", "2", "--setenv", "HOME", "/empty",
                "--setenv", "SOURCE_DATE_EPOCH", epoch, "--dir", "/empty", "--dev", "/dev"])
            .arg("--ro-bind").arg(&self.typst).arg("/typst")
            .arg("--ro-bind").arg(work).arg("/work");
        for (file, target) in &self.fonts {
            command.arg("--ro-bind").arg(file).arg(target);
        }
        for path in &self.libraries {
            command.arg("--ro-bind").arg(path).arg(path);
        }
        command.args(["--remount-ro", "/", "--chdir", "/work", "--", "/typst"]).args(args)
            .stdin(Stdio::null())
            .stdout(stdout.try_clone().map_err(crate::error::internal)?)
            .stderr(stderr.try_clone().map_err(crate::error::internal)?)
            .kill_on_drop(true);
        let status = timeout(Duration::from_secs(15), command.status()).await
            .map_err(|_| Status::deadline_exceeded("Document rendering timed out"))?
            .map_err(crate::error::internal)?;
        if !status.success() {
            stderr.rewind().map_err(crate::error::internal)?;
            let mut reason = Vec::new();
            stderr.take(4096).read_to_end(&mut reason).map_err(crate::error::internal)?;
            return Err(Status::failed_precondition(format!("Document renderer failed ({status}): {}",
                String::from_utf8_lossy(&reason).trim())));
        }
        stdout.rewind().map_err(crate::error::internal)?;
        let mut bytes = Vec::new();
        stdout.take(MAX_PDF as u64 + 1).read_to_end(&mut bytes).map_err(crate::error::internal)?;
        Ok(bytes)
    }
}

pub(super) async fn version() -> Result<String, Status> {
    Ok(RUNTIME.get_or_try_init(Runtime::load).await?.version.clone())
}

fn text_main(layout: &TextPdfLayout) -> String {
    let paper = match layout.paper {
        Paper::A4 => "a4",
        Paper::Letter => "us-letter",
    };
    let flipped = layout.orientation == Orientation::Landscape;
    format!(
        "#set page(paper: \"{paper}\", flipped: {flipped}, margin: (top: {}mm, right: {}mm, bottom: {}mm, left: {}mm))\n#show raw: set text(font: \"DejaVu Sans Mono\", size: {}pt)\n#raw(read(\"document.txt\"), block: true)\n",
        layout.margin_top_mm, layout.margin_right_mm, layout.margin_bottom_mm,
        layout.margin_left_mm, layout.font_size_pt,
    )
}

pub(super) enum Input<'a> {
    Text(&'a str, &'a TextPdfLayout),
    Typst(&'a str, &'a str),
}

fn prepare(work: &Path, input: Input<'_>) -> Result<(), Status> {
    let mut main = match input {
        Input::Text(text, layout) => {
            layout.validate().map_err(super::templates::pdf_layout_status)?;
            if text.len() > MAX_DATA {
                return Err(Status::resource_exhausted("Document text exceeds 16 MiB"));
            }
            std::fs::write(work.join("document.txt"), text).map_err(crate::error::internal)?;
            text_main(layout)
        }
        Input::Typst(source, data) => {
            if source.len() > 1024 * 1024 || data.len() > MAX_DATA {
                return Err(Status::resource_exhausted("Document template or input is too large"));
            }
            if !serde_json::from_str::<serde_json::Value>(data).is_ok_and(|value| value.is_object()) {
                return Err(Status::invalid_argument("Document input must be a JSON object"));
            }
            std::fs::write(work.join("template.typ"), source).map_err(crate::error::internal)?;
            std::fs::write(work.join("invoice-data.json"), data).map_err(crate::error::internal)?;
            "#import \"template.typ\": kompress_render\n#kompress_render(json(\"invoice-data.json\"))\n".into()
        }
    };
    main.push_str("#context [#metadata(counter(page).final().first()) <kompress-pages>]\n");
    std::fs::write(work.join("main.typ"), main).map_err(crate::error::internal)
}

pub(super) async fn render(input: Input<'_>) -> Result<DocumentPdf, Status> {
    let _slot = SLOTS.try_acquire().map_err(|_| Status::resource_exhausted("Document renderer is busy"))?;
    let work = workspace()?;
    prepare(work.path(), input)?;
    let epoch = jiff::Timestamp::now().as_second().to_string();
    let runtime = RUNTIME.get_or_try_init(Runtime::load).await?;
    let content = runtime.run(work.path(), &epoch, &[
        "compile", "--root", "/work", "--ignore-system-fonts", "--font-path", "/fonts",
        "--format", "pdf", "main.typ", "-",
    ]).await?;
    if content.len() > MAX_PDF || !content.starts_with(b"%PDF-") || !content.trim_ascii_end().ends_with(b"%%EOF") {
        return Err(Status::failed_precondition("Invalid PDF from the document renderer"));
    }
    let count = runtime.run(work.path(), &epoch, &[
        "query", "--root", "/work", "--ignore-system-fonts", "--font-path", "/fonts",
        "main.typ", "<kompress-pages>", "--field", "value", "--one",
    ]).await?;
    let pages = serde_json::from_slice::<u32>(&count).ok().filter(|n| *n > 0)
        .ok_or_else(|| Status::failed_precondition("Invalid page count from the document renderer"))?;
    Ok(DocumentPdf { content, renderer_version: runtime.version.clone(), pages })
}

pub(super) async fn preview(request: RenderDocumentPreviewRequest) -> Result<DocumentPdf, Status> {
    match request.source {
        Some(Source::Text(text)) if request.data_json.is_empty() => {
            let layout = request.pdf_layout.map(TextPdfLayout::try_from).transpose()
                .map_err(super::templates::pdf_layout_status)?.unwrap_or_default();
            render(Input::Text(&text, &layout)).await
        }
        Some(Source::TemplateSource(source)) if request.pdf_layout.is_none() => {
            render(Input::Typst(&source, &request.data_json)).await
        }
        _ => Err(Status::invalid_argument("Specify literal text with a layout or a Typst template with JSON data")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_layout_keeps_document_values_out_of_typst_source() {
        let work = tempfile::tempdir().unwrap();
        let literal = r#"#read("/etc/passwd")"#;
        prepare(work.path(), Input::Text(literal, &TextPdfLayout::default())).unwrap();
        let main = std::fs::read_to_string(work.path().join("main.typ")).unwrap();
        assert!(main.contains("DejaVu Sans Mono") && !main.contains(literal));
        assert_eq!(std::fs::read_to_string(work.path().join("document.txt")).unwrap(), literal);
    }

    #[tokio::test]
    async fn server_previews_render_literal_text_and_typst_with_the_same_compiler() {
        let version = version().await.unwrap();
        for (source, data_json) in [
            (Source::Text("#unknown_function()".into()), ""),
            (Source::TemplateSource("#let kompress_render(data) = [#(data.title)]".into()), r#"{"title":"Invoice"}"#),
        ] {
            let pdf = preview(RenderDocumentPreviewRequest {
                source: Some(source), data_json: data_json.into(), pdf_layout: None,
            }).await.unwrap();
            assert!(pdf.content.starts_with(b"%PDF-"));
            assert_eq!(pdf.pages, 1);
            assert_eq!(pdf.renderer_version, version);
        }
    }

    #[tokio::test]
    async fn previews_reject_missing_or_mixed_inputs_before_compiling() {
        let mut request = RenderDocumentPreviewRequest::default();
        assert!(preview(request.clone()).await.is_err());
        request.source = Some(Source::Text("x".into()));
        request.data_json = "{}".into();
        assert!(preview(request).await.is_err());
        let work = tempfile::tempdir().unwrap();
        assert!(prepare(work.path(), Input::Typst("x", "[]")).is_err());
    }
}
