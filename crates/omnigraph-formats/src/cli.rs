//! Local CLI records, including private records in a credential store.
//! User configuration and protocols with external providers have their own
//! contracts, even where a local record stores a copy of a response.

formats! {
    binding("cli.binding", "omnigraph-cli", Operator("auth-state/<sha256>.json"), Json("version"), Rewritten) {
        V2 = 2 => ["resolve", "recover rename"], ["bind", "rename"], [Specimen];
    }
    skill("cli.skill", "omnigraph-cli", Artifact(".omnigraph-skill.json"), Json("format"), Rewritten) {
        V1 = 1 => ["export"], ["export"], [Specimen];
    }
    session("cli.session", "omnigraph-cli", Operator("keychain credential:<sha256>"), Json("version"), Rewritten) {
        V2: u8 = 2 => ["restore"], [], [Specimen];
        V3: u8 = 3 => ["restore"], ["save", "renew"], [Specimen];
    }
    session_index("cli.session_index", "omnigraph-cli", Operator("keychain origin"), Json("version"), Rewritten) {
        V2: u8 = 2 => ["lookup"], ["save", "remove"], [Specimen];
    }
    credential("cli.credential", "omnigraph-cli", Operator("data credential by cluster incarnation"), Json("version"), Rewritten) {
        V2: u8 = 2 => ["lookup"], ["cache"], [Specimen];
    }
    lifecycle("cli.lifecycle", "omnigraph-cli", Operator("lifecycle/<sha256>/pending-lifecycle.json and accepted-lifecycle.json requests"), Json("version"), Rewritten) {
        V1 = 1 => ["resume"], ["submit", "record"], [Specimen];
    }
    organization("cli.organization", "omnigraph-cli", Operator("organization/<sha256>/requests.json entries"), Json("version"), Rewritten) {
        V1: u8 = 1 => ["resume"], ["record"], [Specimen];
    }
    m2m("cli.m2m", "omnigraph-cli", Operator("organization/<sha256>/m2m-applications.json entries"), Json("version"), Rewritten) {
        V1: u8 = 1 => ["resume"], ["record"], [Specimen];
    }
}
