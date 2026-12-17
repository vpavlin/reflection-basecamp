//! Reflection for Logos Basecamp: collaborative notes that sync over Logos Delivery.
//!
//! The engine is p2panda's Reflection (`reflection-node`, Logos backend) with the document
//! layer of the GTK app re-done without glib (see `engine`). Transports are loam_core, the
//! host's shared Logos node (see `loam`), and p2panda_core, its shared p2panda node (see
//! `panda`): one of them or both (setting `networks`).
//!
//! The trait below is the module's contract: the builder derives the `.lidl` from it. Every
//! method returns a JSON object, `{"ok": true, ...}` or `{"ok": false, "error": "..."}`.

mod engine;
mod loam;
mod panda;

/// The methods the Reflection view calls.
pub trait ReflectionCoreModule: Send + 'static {
    /// The list of notes, transport status, and the open note when `doc_id` is not empty. Also
    /// `networks` (the networks in use: "logos", "p2panda" or "both") and `networkStatus`
    /// (`{logos: {used, connected, peers, status}, p2panda: {used, connected, peers, open,
    /// error}}`).
    fn state(&mut self, doc_id: String) -> String;

    /// A new note whose first line is `title`. Returns its id and content.
    fn create_document(&mut self, title: String) -> String;

    /// Open a note someone shared, by its id (64 hex characters).
    fn join_document(&mut self, doc_id: String) -> String;

    /// The user's text for a note, edited starting from `base_version` (from `state`).
    fn set_text(&mut self, doc_id: String, base_version: String, text: String) -> String;

    /// Stop syncing a note and forget it on this device.
    fn remove_document(&mut self, doc_id: String) -> String;

    /// Debug: messages this device sent and received over Logos Delivery, per RLN epoch and per
    /// note, with the budget the engine plans for.
    fn stats(&mut self) -> String;

    /// This device's Logos Chat address for a note (`""` to stop): sent to the others while the
    /// note is open, and to each newcomer. Theirs come back in `state(doc_id)` as
    /// `current.chatAddresses`, an object author -> address (authors as in `current.online`;
    /// an address stays after its author goes offline, so read it together with `online`).
    /// Setting the same address again re-sends it, at most every 10 s. Returns
    /// `{ok, changed, sent}`.
    fn set_chat_address(&mut self, doc_id: String, address: String) -> String;

    /// Where the user's cursor is: UTF-16 offsets `position` and selection `anchor` into the
    /// text of `base_version`. Sent to the others only if cursor sharing is on.
    fn set_cursor(
        &mut self,
        doc_id: String,
        base_version: String,
        position: String,
        anchor: String,
    ) -> String;

    /// Settings: `budget` (pretend messages per RLN epoch, null for no limit), `shareCursor`,
    /// `networks` ("logos", the default, "p2panda" or "both"; `syncMode` is its old name).
    fn settings(&mut self) -> String;

    /// Change settings, given as a JSON object with any of the keys of `settings`.
    fn set_settings(&mut self, changes: String) -> String;

    /// Networks "p2panda" only, kept for compatibility: ask p2panda_core to bridge a note to Logos
    /// (pending until the user confirms it in the p2panda view). Use networks "both" instead.
    fn bridge_note(&mut self, doc_id: String, on: String) -> String;

    /// Called once the module is wired to the host.
    #[cfg(not(test))]
    fn on_context_ready(&mut self, _ctx: &RustModuleContext) {}
}

#[cfg(not(test))]
include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/generated/provider_gen.rs"
));

#[cfg(not(test))]
mod module;

#[cfg(not(test))]
#[no_mangle]
pub extern "Rust" fn logos_module_install() {
    install::<module::Core>();
}
