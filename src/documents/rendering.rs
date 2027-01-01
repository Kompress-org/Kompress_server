//! A single render runs in a short-lived copy of the server. Only a template
//! and its data cross the pipe, and all Typst file lookups are in memory.
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{ExitCode, Stdio};
use std::time::Duration;

use common::proto::kompress::document_data::{
    DocumentPdf, RenderDocumentPreviewRequest, render_document_preview_request::Source,
};
use common::text_pdf::{Orientation, Paper, TextPdfLayout};
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::timeout;
use tonic::Status;
use typst::diag::{FileError, FileResult, SourceDiagnostic};
use typst::foundations::{Bytes, Datetime, Duration as TypstDuration, Label, Selector, Value};
use typst::introspection::{Introspector, MetadataElem};
use typst::syntax::{FileId, RootedPath, Source as TypstSource, VirtualPath, VirtualRoot, package::PackageVersion};
use typst::text::{Font, FontBook};
use typst::utils::{LazyHash, PicoStr};
use typst::{Library, LibraryExt, World};
use typst_layout::PagedDocument;

const MAX_DATA: usize = 16 * 1024 * 1024;
const MAX_TEMPLATE: usize = 1024 * 1024;
const MAX_PDF: usize = 32 * 1024 * 1024;
const MAX_REQUEST: usize = MAX_DATA + MAX_TEMPLATE + 1024;
const MAX_WARNINGS: usize = 32;
const MAX_WARNING_CHARS: usize = 512;
// A character has at most 4 bytes, the rest is the frame of the message.
const MAX_RESPONSE: usize = MAX_PDF + MAX_WARNINGS * (MAX_WARNING_CHARS * 4 + 8) + 1024;

// Previews can occupy only one of the two workers. Issues can use either.
static SLOTS: Semaphore = Semaphore::const_new(2);
static PREVIEWS: Semaphore = Semaphore::const_new(1);

fn compiler_version() -> String {
    format!("typst {}", PackageVersion::compiler())
}

pub(super) async fn version() -> Result<String, Status> {
    Ok(compiler_version())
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

// The worker accepts no paths, profile names, credentials or command options.
#[derive(Clone, Message)]
struct Job {
    #[prost(string, tag = "1")]
    main: String,
    #[prost(string, optional, tag = "2")]
    template: Option<String>,
    #[prost(string, tag = "3")]
    data: String,
    // Invoice previews and confirmations use the same date, including an
    // absent date. Neither imports the worker's wall clock into the PDF.
    #[prost(string, optional, tag = "4")]
    invoice_date: Option<String>,
}

fn prepare(input: Input<'_>) -> Result<Job, Status> {
    match input {
        Input::Text(text, layout) => {
            layout.validate().map_err(super::templates::pdf_layout_status)?;
            if text.len() > MAX_DATA {
                return Err(Status::resource_exhausted("Document text exceeds 16 MiB"));
            }
            Ok(Job { main: text_main(layout), template: None, data: text.into(), invoice_date: None })
        }
        Input::Typst(source, data) => {
            if source.len() > MAX_TEMPLATE || data.len() > MAX_DATA {
                return Err(Status::resource_exhausted("Document template or input is too large"));
            }
            if !data.trim_start().starts_with('{') || serde_json::from_str::<serde::de::IgnoredAny>(data).is_err() {
                return Err(Status::invalid_argument("Document input must be a JSON object"));
            }
            Ok(Job {
                main: "#import \"template.typ\": kompress_render\n#kompress_render(json(\"invoice-data.json\"))\n".into(),
                template: Some(source.into()),
                data: data.into(),
                invoice_date: None,
            })
        }
    }
}

/// The template and its data stand beside the main source.
fn sibling(name: &'static str) -> FileId {
    let path = VirtualPath::new(name).expect("a plain file name stays inside the project");
    RootedPath::new(VirtualRoot::Project, path).intern()
}

struct DocumentWorld {
    library: LazyHash<Library>,
    book: LazyHash<FontBook>,
    fonts: Vec<Font>,
    main: TypstSource,
    template: Option<TypstSource>,
    data_id: FileId,
    data: Bytes,
    now: jiff::Timestamp,
    invoice_date: Option<String>,
}

impl DocumentWorld {
    fn new(job: Job) -> Self {
        // Typst already includes DejaVu Sans Mono and its default math and serif fonts.
        let sans: [&[u8]; 4] = [
            include_bytes!("fonts/DejaVuSans.ttf"),
            include_bytes!("fonts/DejaVuSans-Bold.ttf"),
            include_bytes!("fonts/DejaVuSans-Oblique.ttf"),
            include_bytes!("fonts/DejaVuSans-BoldOblique.ttf"),
        ];
        let fonts: Vec<_> = typst_assets::fonts().chain(sans)
            .flat_map(|bytes| Font::iter(Bytes::new(bytes))).collect();
        let main = TypstSource::detached(job.main);
        let data_name = if job.template.is_some() { "invoice-data.json" } else { "document.txt" };
        Self {
            library: LazyHash::new(Library::default()),
            book: LazyHash::new(FontBook::from_fonts(&fonts)),
            fonts,
            template: job.template.map(|source| TypstSource::new(sibling("template.typ"), source)),
            data_id: sibling(data_name),
            main,
            data: Bytes::from_string(job.data),
            now: jiff::Timestamp::now(),
            invoice_date: job.invoice_date,
        }
    }
}

impl World for DocumentWorld {
    fn library(&self) -> &LazyHash<Library> { &self.library }
    fn book(&self) -> &LazyHash<FontBook> { &self.book }
    fn font(&self, index: usize) -> Option<Font> { self.fonts.get(index).cloned() }
    fn main(&self) -> FileId { self.main.id() }

    fn source(&self, id: FileId) -> FileResult<TypstSource> {
        if id == self.main.id() {
            return Ok(self.main.clone());
        }
        self.template.as_ref().filter(|source| source.id() == id).cloned().ok_or(FileError::AccessDenied)
    }

    fn file(&self, id: FileId) -> FileResult<Bytes> {
        if id == self.data_id { Ok(self.data.clone()) } else { Err(FileError::AccessDenied) }
    }

    fn today(&self, offset: Option<TypstDuration>) -> Option<Datetime> {
        let date = if let Some(date) = &self.invoice_date {
            date.parse::<jiff::civil::Date>().ok()?
        } else {
            let offset = jiff::SignedDuration::try_from_secs_f64(offset.map_or(0.0, |offset| offset.seconds())).ok()?;
            self.now.checked_add(offset).ok()?.to_zoned_datetime(jiff::tz::TimeZone::UTC).date()
        };
        Datetime::from_ymd(date.year().into(), date.month() as u8, date.day() as u8)
    }
}

fn diagnostic(errors: typst::ecow::EcoVec<SourceDiagnostic>) -> String {
    errors.first().map(|error| {
        // A template refuses to print with `panic("...")`. Its own text is the whole message.
        error.message.strip_prefix("panicked with: ").unwrap_or(&error.message).chars().take(768).collect()
    }).unwrap_or_else(|| "Document compilation failed".into())
}

/// What the template itself warns about, in document order: `#metadata("...") <kompress-warning>`.
/// Warnings of the compiler, such as an unknown font, are for the author of the template
/// and stay out.
fn template_warnings(doc: &PagedDocument) -> Vec<String> {
    let mut warnings = Vec::new();
    let Some(label) = Label::new(PicoStr::intern("kompress-warning")) else { return warnings };
    for element in doc.introspector().query(&Selector::Label(label)) {
        if warnings.len() == MAX_WARNINGS {
            break;
        }
        let Some(metadata) = element.to_packed::<MetadataElem>() else { continue };
        let Value::Str(text) = &metadata.value else { continue };
        let text: String = text.as_str().trim().chars().take(MAX_WARNING_CHARS).collect();
        if !text.is_empty() && !warnings.contains(&text) {
            warnings.push(text);
        }
    }
    warnings
}

fn compile(job: Job) -> Result<DocumentPdf, String> {
    let world = DocumentWorld::new(job);
    let doc = typst::compile::<PagedDocument>(&world).output.map_err(diagnostic)?;
    let pages = u32::try_from(doc.pages().len()).map_err(|_| "Too many document pages")?;
    let utc = world.now.to_zoned_datetime(jiff::tz::TimeZone::UTC);
    let timestamp = Datetime::from_ymd_hms(
        utc.year().into(), utc.month() as u8, utc.day() as u8,
        utc.hour() as u8, utc.minute() as u8, utc.second() as u8,
    ).filter(|_| world.invoice_date.is_none()).map(typst_pdf::Timestamp::new_utc);
    let options = typst_pdf::PdfOptions { timestamp, ..Default::default() };
    let content = typst_pdf::pdf(&doc, &options).map_err(diagnostic)?;
    if content.len() > MAX_PDF {
        return Err("Document PDF exceeds 32 MiB".into());
    }
    Ok(DocumentPdf { content, renderer_version: compiler_version(), pages, warnings: template_warnings(&doc) })
}

#[cfg(unix)]
fn limit_worker() -> std::io::Result<()> {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    #[cfg(target_os = "linux")]
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    for (resource, cap) in [
        (Resource::Core, 0),
        (Resource::Cpu, 12),
        #[cfg(not(any(target_vendor = "apple", target_os = "openbsd")))]
        (Resource::As, 1536 * 1024 * 1024),
    ] {
        let inherited = getrlimit(resource);
        let limit = Some(inherited.current.unwrap_or(cap).min(cap));
        setrlimit(resource, Rlimit { current: limit, maximum: limit })?;
    }
    Ok(())
}

fn read_job() -> Result<Job, String> {
    #[cfg(unix)]
    limit_worker().map_err(|_| "Could not limit document worker resources")?;
    let mut buffer = Vec::new();
    std::io::stdin().lock().take(MAX_REQUEST as u64 + 1).read_to_end(&mut buffer)
        .map_err(|_| "Could not read document input")?;
    if buffer.len() > MAX_REQUEST {
        return Err("Document input is too large".into());
    }
    Job::decode(buffer.as_slice()).map_err(|_| "Invalid document worker input".into())
}

/// Invoked before database, logging and Tokio setup. The only output is a
/// binary DocumentPdf on success or a bounded diagnostic on failure.
pub fn run_render_worker() -> ExitCode {
    match read_job().and_then(compile) {
        Ok(pdf) if std::io::stdout().lock().write_all(&pdf.encode_to_vec()).is_ok() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(message) => {
            let _ = std::io::stdout().lock().write_all(message.as_bytes());
            ExitCode::FAILURE
        }
    }
}

fn worker_path() -> std::io::Result<PathBuf> {
    let exe = std::env::current_exe()?;
    // Cargo integration tests run in deps/ with the actual server beside it.
    if let Some(dir) = exe.parent()
        && dir.ends_with("deps")
        && exe.file_stem().and_then(|name| name.to_str()).and_then(|name| name.rsplit_once('-'))
            .is_some_and(|(_, hash)| hash.len() == 16 && hash.bytes().all(|c| c.is_ascii_hexdigit()))
    {
        return Ok(dir.join("..").join(format!("server{}", std::env::consts::EXE_SUFFIX)));
    }
    // Running via the proc handle keeps the same compiler even if the package
    // is replaced while this server is still running.
    #[cfg(target_os = "linux")]
    if std::path::Path::new("/proc/self/exe").is_file() {
        return Ok(PathBuf::from("/proc/self/exe"));
    }
    Ok(exe)
}

async fn worker(job: Job) -> Result<DocumentPdf, Status> {
    let mut child = Command::new(worker_path().map_err(crate::error::internal)?)
        .env_clear().env("RAYON_NUM_THREADS", "2")
        .arg("--render-worker")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null())
        .kill_on_drop(true).spawn().map_err(crate::error::internal)?;
    let mut stdin = child.stdin.take().ok_or_else(|| Status::internal("No document worker input"))?;
    stdin.write_all(&job.encode_to_vec()).await.map_err(crate::error::internal)?;
    drop(stdin);
    let stdout = child.stdout.take().ok_or_else(|| Status::internal("No document worker output"))?;
    let mut buffer = Vec::new();
    stdout.take(MAX_RESPONSE as u64 + 1).read_to_end(&mut buffer).await.map_err(crate::error::internal)?;
    if buffer.len() > MAX_RESPONSE {
        return Err(Status::resource_exhausted("Document worker output is too large"));
    }
    if !child.wait().await.map_err(crate::error::internal)?.success() {
        let message = buffer.get(..buffer.len().min(4096)).and_then(|b| std::str::from_utf8(b).ok())
            .filter(|s| !s.is_empty()).unwrap_or("Document worker stopped before completing the PDF");
        return Err(Status::failed_precondition(message));
    }
    let pdf = DocumentPdf::decode(buffer.as_slice()).map_err(crate::error::internal)?;
    if pdf.pages == 0 || pdf.content.len() > MAX_PDF || !pdf.content.starts_with(b"%PDF-")
        || !pdf.content.trim_ascii_end().ends_with(b"%%EOF")
    {
        return Err(Status::failed_precondition("Invalid PDF from the document renderer"));
    }
    Ok(pdf)
}

pub(crate) enum Purpose {
    Preview,
    Issue,
}

async fn permits<'a>(
    purpose: Purpose, slots: &'a Semaphore, previews: &'a Semaphore,
) -> Result<(Option<SemaphorePermit<'a>>, SemaphorePermit<'a>), Status> {
    // Try immediately, then give both permits one shared five-second budget.
    // Each retry can proceed as soon as a worker is free.
    for millis in [0, 500, 1500, 3000] {
        let acquire = async {
            let preview = match purpose {
                Purpose::Preview => Some(previews.acquire().await?),
                Purpose::Issue => None,
            };
            Ok::<_, tokio::sync::AcquireError>((preview, slots.acquire().await?))
        };
        match timeout(Duration::from_millis(millis), acquire).await {
            Ok(Ok(permits)) => return Ok(permits),
            Ok(Err(_)) => break,
            Err(_) => continue,
        }
    }
    let mut status = crate::i18n::status(tonic::Code::ResourceExhausted, "server-document-renderer-busy");
    status.metadata_mut().insert(
        common::grpc_error::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(common::grpc_error::DOCUMENT_RENDERER_BUSY_REASON),
    );
    Err(status)
}

pub(super) async fn frozen(
    input: Input<'_>, invoice_date: &str, purpose: Purpose,
) -> Result<DocumentPdf, Status> {
    run(input, Some(invoice_date), purpose).await
}

pub(super) async fn render(input: Input<'_>) -> Result<DocumentPdf, Status> {
    run(input, None, Purpose::Issue).await
}

async fn run(input: Input<'_>, invoice_date: Option<&str>, purpose: Purpose) -> Result<DocumentPdf, Status> {
    let mut job = prepare(input)?;
    job.invoice_date = invoice_date.map(str::to_owned);
    let _permits = permits(purpose, &SLOTS, &PREVIEWS).await?;
    timeout(Duration::from_secs(15), worker(job)).await
        .map_err(|_| Status::deadline_exceeded("Document rendering timed out"))?
}

pub(super) async fn preview(request: RenderDocumentPreviewRequest) -> Result<DocumentPdf, Status> {
    match request.source {
        Some(Source::Text(text)) if request.data_json.is_empty() => {
            let layout = request.pdf_layout.map(TextPdfLayout::try_from).transpose()
                .map_err(super::templates::pdf_layout_status)?.unwrap_or_default();
            run(Input::Text(&text, &layout), None, Purpose::Preview).await
        }
        Some(Source::TemplateSource(source)) if request.pdf_layout.is_none() => {
            run(Input::Typst(&source, &request.data_json), None, Purpose::Preview).await
        }
        _ => Err(Status::invalid_argument("Specify literal text with a layout or a Typst template with JSON data")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_layout_keeps_document_values_out_of_typst_source() {
        let literal = r#"#read("/etc/passwd")"#;
        let job = prepare(Input::Text(literal, &TextPdfLayout::default())).unwrap();
        assert!(job.main.contains("DejaVu Sans Mono") && !job.main.contains(literal));
        assert_eq!(job.data, literal);
    }

    #[test]
    fn server_previews_render_literal_text_and_typst_with_the_same_compiler() {
        let layout = TextPdfLayout::default();
        for input in [
            Input::Text("#unknown_function() ČŠŽ ľščťž őű", &layout),
            Input::Typst("#let kompress_render(data) = [#(data.title)]", r#"{"title":"Invoice"}"#),
        ] {
            let pdf = compile(prepare(input).unwrap()).unwrap();
            assert!(pdf.content.starts_with(b"%PDF-"));
            assert_eq!(pdf.pages, 1);
            assert_eq!(pdf.renderer_version, compiler_version());
            assert!(pdf.warnings.is_empty());
        }
    }

    #[test]
    fn a_template_warns_about_missing_data_and_still_prints() {
        let source = r#"#let kompress_render(data) = {
            set page(width: 100mm)
            set text(font: "No such font")
            if data.buyer == none { [#metadata("  Chýba kupujúci ") <kompress-warning>] }
            [#metadata("Chýba suma") <kompress-warning>]
            [#metadata("Chýba kupujúci") <kompress-warning>]
            [#metadata(" ") <kompress-warning>]
            [#metadata(42) <kompress-warning>]
            [#metadata("Iná značka") <note>]
            [Text <kompress-warning>]
        }"#;
        let job = prepare(Input::Typst(source, r#"{"buyer":null}"#)).unwrap();
        // The compiler complains about the font. That is not for the person who prints.
        assert!(!typst::compile::<PagedDocument>(&DocumentWorld::new(job.clone())).warnings.is_empty());
        let pdf = compile(job).unwrap();
        assert!(pdf.content.starts_with(b"%PDF-"));
        assert_eq!(pdf.pages, 1);
        assert_eq!(pdf.warnings, ["Chýba kupujúci", "Chýba suma"]);
    }

    #[test]
    fn template_warnings_stay_few_and_short() {
        let source = r#"#let kompress_render(data) = {
            for i in range(40) { [#metadata(str(i) + "ž" * 600) <kompress-warning>] }
            [Invoice]
        }"#;
        let pdf = compile(prepare(Input::Typst(source, "{}")).unwrap()).unwrap();
        assert_eq!(pdf.warnings.len(), MAX_WARNINGS);
        assert!(pdf.warnings.iter().all(|text| text.chars().count() == MAX_WARNING_CHARS));
        assert!(pdf.warnings[0].starts_with("0ž") && pdf.warnings[MAX_WARNINGS - 1].starts_with("31ž"));
        assert!(pdf.encoded_len() - pdf.content.len() <= MAX_RESPONSE - MAX_PDF);
    }

    #[test]
    fn a_template_can_refuse_to_print() {
        let source = r#"#let kompress_render(data) = panic("Chýba číslo")"#;
        let error = compile(prepare(Input::Typst(source, "{}")).unwrap()).unwrap_err();
        assert_eq!(error, "Chýba číslo");
        // An error in the template itself keeps the message of the compiler.
        let source = "#let kompress_render(data) = data.number";
        let error = compile(prepare(Input::Typst(source, "{}")).unwrap()).unwrap_err();
        assert!(error.contains("number"), "{error}");
    }

    #[test]
    fn frozen_invoice_pdfs_use_the_reviewed_date_and_repeat_byte_for_byte() {
        let source = r#"#let kompress_render(data) = [
            #datetime.today().display() #data.number
        ]"#;
        let mut job = prepare(Input::Typst(source, r#"{"number":"F-1"}"#)).unwrap();
        job.invoice_date = Some("2027-01-09".into());
        let world = DocumentWorld::new(job.clone());
        assert_eq!(world.today(None), Datetime::from_ymd(2027, 1, 9));
        let original = compile(job.clone()).unwrap();
        assert_eq!(compile(job.clone()).unwrap().content, original.content);
        job.invoice_date = Some("2027-01-10".into());
        assert_ne!(compile(job).unwrap().content, original.content);
    }

    #[test]
    #[ignore = "requires the parent checkout's Sklad a predaj invoice form"]
    fn shipped_invoice_form_prints_an_unfinished_draft_and_names_its_gaps() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../profile_export1/sklad_a_predaj/invoice.typ");
        let source = std::fs::read_to_string(path).unwrap();
        let empty = "Chýbajú údaje: číslo faktúry, názov predávajúceho, názov kupujúceho, dátum vyhotovenia, \
            dátum splatnosti, základ DPH spolu, DPH spolu, suma na úhradu, položky faktúry, rozpis DPH, \
            adresa predávajúceho, adresa kupujúceho, IČ DPH predávajúceho, dátum dodania, typ dokladu";
        let started = "Chýbajú údaje: názov predávajúceho, názov kupujúceho, dátum splatnosti, \
            základ DPH spolu, DPH spolu, suma na úhradu, adresa predávajúceho, adresa kupujúceho, \
            IČ DPH predávajúceho, dátum dodania, množstvo položky, cena položky, sadzba DPH položky, typ dokladu";
        for (data, gaps) in [
            ("{}", empty),
            (r#"{"einvoices":{"Number":null,"Issue date":"","Seller tax id":null,"Buyer electronic address":null},"einvoice_accounts":[],
                "einvoice_references":[],"einvoice_lines":[],"einvoice_vat":[]}"#, empty),
            (r#"{"einvoices":{"Number":"F-1","Issue date":"2027-01-09","Buyer electronic address":null},
                "einvoice_lines":[{"einvoice_lines":{"Item":null,"Quantity":null,"Unit price":null,"VAT rate":null}}],
                "einvoice_vat":[{"einvoice_vat":{"VAT rate":null}},{"einvoice_vat":{"VAT rate":"23.00"}}]}"#, started),
        ] {
            let pdf = compile(prepare(Input::Typst(&source, data)).unwrap()).unwrap();
            assert_eq!((pdf.pages, pdf.warnings), (1, vec![gaps.to_owned()]));
        }
    }

    #[test]
    fn today_follows_the_offset_the_template_asks_for() {
        for (offset, date) in [("", "2027-01-09"), ("offset: 1", "2027-01-10")] {
            let source = format!("#let kompress_render(data) = panic(datetime.today({offset}).display())");
            let mut world = DocumentWorld::new(prepare(Input::Typst(&source, "{}")).unwrap());
            world.now = "2027-01-09T23:30:00Z".parse().unwrap();
            let errors = typst::compile::<PagedDocument>(&world).output.unwrap_err();
            assert!(diagnostic(errors).ends_with(date));
        }
    }

    #[test]
    fn invoice_templates_render_structured_money_and_optional_links() {
        let data = r#"{
            "invoice":{"number":"42","total":{"amount":"12.30","currency":"EUR"}},
            "customer":null, "supplier":null,
            "items":[{"description":"Čaj","unit_price":{"amount":"10.00","currency":"EUR"}}]
        }"#;
        for template in [
            include_str!("../../simulation2/invoice.typ"),
            include_str!("../../simulation2/purchase_invoice.typ"),
        ] {
            let pdf = compile(prepare(Input::Typst(template, data)).unwrap()).unwrap();
            assert_eq!(pdf.pages, 1);
            assert!(pdf.content.starts_with(b"%PDF-"));
        }
    }

    #[test]
    fn physical_pages_ignore_counter_resets_and_template_labels() {
        let template = r#"#let kompress_render(data) = [
            Title <kompress-pages>
            #pagebreak()
            #counter(page).update(0)
            Content
        ]"#;
        let pdf = compile(prepare(Input::Typst(template, "{}")).unwrap()).unwrap();
        assert_eq!(pdf.pages, 2);
    }

    #[test]
    fn world_exposes_only_the_supplied_data_source_and_fonts() {
        let world = DocumentWorld::new(prepare(Input::Typst("template", "{}")).unwrap());
        assert!(world.book().contains_family("dejavu sans"));
        assert!(world.book().contains_family("dejavu sans mono"));
        assert_eq!(world.file(world.data_id).unwrap().as_slice(), b"{}");
        assert!(VirtualPath::new("../.env").is_err());
        for name in ["/etc/passwd", ".env", "document.txt"] {
            let file = sibling(name);
            assert!(matches!(world.file(file), Err(FileError::AccessDenied)));
            assert!(matches!(world.source(file), Err(FileError::AccessDenied)));
        }
        let package = VirtualRoot::Package("@preview/example:1.0.0".parse().unwrap());
        let package = RootedPath::new(package, VirtualPath::new("template.typ").unwrap()).intern();
        assert!(matches!(world.source(package), Err(FileError::AccessDenied)));
        assert!(matches!(world.file(package), Err(FileError::AccessDenied)));
    }

    #[tokio::test(start_paused = true)]
    async fn previews_leave_capacity_for_issuance() {
        let slots = Semaphore::new(2);
        let previews = Semaphore::new(1);
        let _preview = permits(Purpose::Preview, &slots, &previews).await.unwrap();
        let busy = permits(Purpose::Preview, &slots, &previews).await.unwrap_err();
        assert_eq!(busy.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
            common::grpc_error::DOCUMENT_RENDERER_BUSY_REASON);
        let _issuing = permits(Purpose::Issue, &slots, &previews).await.unwrap();
        assert!(slots.try_acquire().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn busy_renderer_wakes_during_the_last_retry() {
        let slots = Semaphore::new(1);
        let previews = Semaphore::new(1);
        let worker = slots.acquire().await.unwrap();
        let start = tokio::time::Instant::now();
        let (reserved, ()) = tokio::join!(permits(Purpose::Preview, &slots, &previews), async {
            tokio::time::sleep(Duration::from_millis(2300)).await;
            drop(worker);
        });
        let _reserved = reserved.unwrap();
        assert!((2300..2400).contains(&start.elapsed().as_millis()));
        assert_eq!(slots.available_permits(), 0);
        assert_eq!(previews.available_permits(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn busy_renderer_returns_a_distinct_reason_after_one_shared_wait_budget() {
        let slots = Semaphore::new(0);
        let previews = Semaphore::new(1);
        for purpose in [Purpose::Preview, Purpose::Issue] {
            let start = tokio::time::Instant::now();
            let busy = permits(purpose, &slots, &previews).await.unwrap_err();
            assert!((5000..5100).contains(&start.elapsed().as_millis()));
            assert_eq!(busy.code(), tonic::Code::ResourceExhausted);
            assert_eq!(busy.metadata().get(common::grpc_error::ERROR_REASON_METADATA_KEY).unwrap(),
                common::grpc_error::DOCUMENT_RENDERER_BUSY_REASON);
            assert_eq!(busy.metadata().get("kompress-message-key").unwrap(), "server-document-renderer-busy");
            assert_eq!(previews.available_permits(), 1);
        }
    }

    #[tokio::test]
    async fn previews_reject_missing_or_mixed_inputs_before_compiling() {
        let mut request = RenderDocumentPreviewRequest::default();
        assert!(preview(request.clone()).await.is_err());
        request.source = Some(Source::Text("x".into()));
        request.data_json = "{}".into();
        assert!(preview(request).await.is_err());
        assert!(prepare(Input::Typst("x", "[]")).is_err());
    }
}
