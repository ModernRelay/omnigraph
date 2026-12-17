//! Local CLI records, including private records in a credential store.
//! User configuration and protocols with external providers have their own
//! contracts, even where a local record stores a copy of a response.

formats! {
    binding("cli.binding", "omnigraph-cli", Operator("auth-state/<sha256>.json"), Json("version"), Rewritten) {
        V1 = 1 => ["resolve", "recover rename"], ["bind", "rename"], [Gap("writer specimen")];
    }
    skill("cli.skill", "omnigraph-cli", Artifact(".omnigraph-skill.json"), Json("format"), Rewritten) {
        V1 = 1 => ["export"], ["export"], [Gap("writer specimen")];
    }
    session("cli.session", "omnigraph-cli", Operator("keychain credential:<sha256>"), Json("version"), Rewritten) {
        V2: u8 = 2 => ["restore"], ["save", "renew"], [Gap("fake session specimen")];
    }
    session_index("cli.session_index", "omnigraph-cli", Operator("keychain origin"), Json("version"), Rewritten) {
        V2: u8 = 2 => ["lookup"], ["save", "remove"], [Gap("fake session index specimen")];
    }
    credential("cli.credential", "omnigraph-cli", Operator("data credential by cluster incarnation"), Json("version"), Rewritten) {
        V2: u8 = 2 => ["lookup"], ["cache"], [Gap("fake credential specimen")];
    }
    lifecycle("cli.lifecycle", "omnigraph-cli", Operator("lifecycle/<sha256>/pending-lifecycle.json and accepted-lifecycle.json requests"), Json("version"), Rewritten) {
        V1 = 1 => ["resume", "recover"], ["submit", "record", "recover"], [Gap("writer specimen")];
    }
    legacy_context("cli.legacy_context", "omnigraph-cli", Artifact(".omnigraph/context"), Custom("YAML version"), Rewritten) {
        V2: u8 = 2 => ["recover"], [], [Gap("legacy checkout")];
    }
    legacy_accepted("cli.legacy_accepted", "omnigraph-cli", Artifact(".omnigraph/last-lifecycle.json and archived legacy-accepted.json entries"), Json("version"), Rewritten) {
        V1: u8 = 1 => ["recover", "lookup"], ["archive"], [Gap("legacy checkout")];
    }
    custody_migration("cli.custody_migration", "omnigraph-cli", Artifact(".omnigraph/target-custody-migrated.json"), Json("version"), Rewritten) {
        V1: u8 = 1 => ["recover"], ["recover"], [Gap("writer specimen")];
    }
    organization("cli.organization", "omnigraph-cli", Operator("organization/<sha256>/requests.json entries"), Json("version"), Rewritten) {
        V1: u8 = 1 => ["resume"], ["record"], [Gap("writer specimen")];
    }
    m2m("cli.m2m", "omnigraph-cli", Operator("organization/<sha256>/m2m-applications.json entries"), Json("version"), Rewritten) {
        V1: u8 = 1 => ["resume"], ["record"], [Gap("writer specimen")];
    }
}
