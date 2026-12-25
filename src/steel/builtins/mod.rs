pub mod functions;
pub(crate) mod money;

use steel::steel_vm::engine::Engine;

pub(crate) fn register_all(engine: &mut Engine) {
    functions::register(engine);
    money::register(engine);
    common::steel::einvoice::register(engine);
}
