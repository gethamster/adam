//! Append-only framework announcements, rebuilt per step and compared against durable history.
use adam_context::{ContextContainer, ContextReaderExt, context_key};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone)]
pub struct Announcement {
    pub value: String,
    pub render: Arc<dyn Fn(Option<&str>) -> Option<String> + Send + Sync>,
}
impl Announcement {
    pub fn new(
        value: impl Into<String>,
        render: impl Fn(Option<&str>) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            value: value.into(),
            render: Arc::new(render),
        }
    }
}
context_key!(transient pub static PENDING_ANNOUNCEMENTS_KEY:BTreeMap<String,Announcement>="eve.pendingAnnouncements");

pub fn set_pending_announcement(
    context: &mut ContextContainer,
    key: &str,
    announcement: Option<Announcement>,
) {
    let mut pending = context
        .get(&PENDING_ANNOUNCEMENTS_KEY)
        .cloned()
        .unwrap_or_default();
    match announcement {
        Some(announcement) => {
            pending.insert(key.into(), announcement);
        }
        None => {
            pending.remove(key);
        }
    }
    context.set_virtual_context(&PENDING_ANNOUNCEMENTS_KEY, pending);
}
pub fn get_pending_announcements(context: &ContextContainer) -> BTreeMap<String, Announcement> {
    context
        .get(&PENDING_ANNOUNCEMENTS_KEY)
        .cloned()
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replaces_and_clears_one_key_without_serializing_renderers() {
        let mut context = ContextContainer::new();
        for key in ["a", "b"] {
            set_pending_announcement(&mut context, key, Some(Announcement::new(key, |_| None)));
        }
        set_pending_announcement(&mut context, "a", Some(Announcement::new("new", |_| None)));
        assert_eq!(get_pending_announcements(&context)["a"].value, "new");
        set_pending_announcement(&mut context, "a", None);
        assert_eq!(
            get_pending_announcements(&context)
                .keys()
                .collect::<Vec<_>>(),
            vec!["b"]
        );
        assert!(
            !adam_context::serialize_context(&context)
                .unwrap()
                .contains_key("eve.pendingAnnouncements")
        );
        context.clear_virtual_context();
        assert!(get_pending_announcements(&context).is_empty());
    }
}
