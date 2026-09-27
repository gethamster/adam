use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::routes::get;
use branch_agent::web::bundle_response;

pub fn __adam_default()->adam::Export {
    define_channel(ChannelDefinition::<()>::new(vec![
        get("/",|request,_| async move {Ok(bundle_response(request.path()))}),
        get("/s",|request,_| async move {Ok(bundle_response(request.path()))}),
        get("/s/:sessionId",|request,_| async move {Ok(bundle_response(request.path()))}),
        get("/assets/:asset",|request,_| async move {Ok(bundle_response(request.path()))}),
    ])).into_export()
}
