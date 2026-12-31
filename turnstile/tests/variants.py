"""Ten single-change faults in the trusted control, independent of submissions."""

EDITS = {
    "identity.consume": (
        "entry.task.id() != id || !matches!(entry.stage, Stage::Reserved(_))",
        "!matches!(entry.stage, Stage::Reserved(_))",
    ),
    "identity.return": (
        "if let Some(Stage::Reserved(ticket)) = t.lookup(id).map(|e| e.stage) {",
        "if let Some(Stage::Reserved(ticket)) = t.slots[id.slot].as_ref().map(|e| e.stage) {",
    ),
    "wake.idle": (
        """Some(Stage::Idle) => {
                let ticket = t.stamp();
                t.publish(id.slot, ticket);
            }""",
        "Some(Stage::Idle) => {}",
    ),
    "wake.in_flight": (
        """Some(Stage::Polling(None)) => {
                // Record the first signal now, but grant no second poll yet.
                let ticket = t.stamp();
                t.entry(id.slot).stage = Stage::Polling(Some(ticket));
            }""",
        "Some(Stage::Polling(None)) => {}",
    ),
    "order.return": (
        """if let Some(Stage::Reserved(ticket)) = t.lookup(id).map(|e| e.stage) {
                t.publish(id.slot, ticket);""",
        """if let Some(Stage::Reserved(_old)) = t.lookup(id).map(|e| e.stage) {
                let ticket = t.stamp();
                t.publish(id.slot, ticket);""",
    ),
    "order.commit": (
        "if let Some(ticket) = wake {",
        "if wake.is_some() {\n                    let ticket = t.stamp();",
    ),
    "cancel.ready": (
        "(Stage::Cancelling, Ok(_)) => Ok(Outcome::Cancelled),",
        """(Stage::Cancelling, Ok(Poll::Ready(()))) => Ok(Outcome::Ready),
            (Stage::Cancelling, Ok(Poll::Pending)) => Ok(Outcome::Cancelled),""",
    ),
    "cancel.repeated": (
        "None | Some(Stage::Cancelling) => return false,",
        "None => return false,\n            Some(Stage::Cancelling) => return true,",
    ),
    "panic.consume": (
        "Err(payload) => std::panic::resume_unwind(payload),",
        "Err(_) => Outcome::Cancelled,",
    ),
    "panic.leak": (
        "(_, Err(payload)) => Err(payload),",
        """(_, Err(payload)) => {
                drop(t);
                std::panic::resume_unwind(payload)
            }""",
    ),
}


def generate(reference: bytes) -> dict[str, bytes]:
    text = reference.decode("utf-8").replace("\r\n", "\n")
    variants = {}
    for label, (old, new) in sorted(EDITS.items()):
        if text.count(old) != 1:
            raise RuntimeError("Invalid trusted variant anchor")
        variants[label] = text.replace(old, new).encode("utf-8")
    return variants
