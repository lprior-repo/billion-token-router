pub const WINDOW: u32 = 131_072;
pub const REPLY: u32 = 16_384;
pub const TEMPLATE_MARGIN: u32 = 4_096;
pub const MIN_ROOM: u32 = 1_024;
pub const CONTEXT_LIMIT: u32 = WINDOW - TEMPLATE_MARGIN - MIN_ROOM;

pub fn remaining_context(context: u32) -> u32 {
    CONTEXT_LIMIT.saturating_sub(context)
}

pub fn reply_budget(context: u32, requested: u32) -> Option<u32> {
    if context > CONTEXT_LIMIT {
        return None;
    }
    let room = WINDOW - TEMPLATE_MARGIN - context;
    let cap = if room < REPLY { room } else { REPLY };
    if requested == 0 {
        Some(1)
    } else if requested < cap {
        Some(requested)
    } else {
        Some(cap)
    }
}
