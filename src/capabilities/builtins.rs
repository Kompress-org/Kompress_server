use super::CapabilityRegistry;

/// The composition root is the only framework file that names domain modules.
pub(crate) fn registry() -> CapabilityRegistry<'static> {
    CapabilityRegistry::new(&[])
}
