"""Print the fixture's seed in Omnigraph's load format.

The 35 records the questions are about, among about 9,000 filler records, so
that printing the whole graph (`omnigraph export`) cannot show the answer: an
agent has to query. The filler never changes an answer: no filler label names
billing, migration or retention, every filler client funds live work, and no
filler person is committed above 80% to live work. Seeded, so every run gets
the same graph.
"""
import json
import random

rng = random.Random(7)
rows = []


def node(type_, **data):
    rows.append({"type": type_, "data": data})


def edge(type_, src, dst, **data):
    rows.append({"edge": type_, "from": src, "to": dst, **({"data": data} if data else {})})


FIRST = ["Ada", "Ben", "Chloe", "Dev", "Elif", "Femi", "Gus", "Hana", "Ines", "Jon", "Kai", "Luz",
         "Milo", "Nora", "Omar", "Pia", "Quinn", "Rosa", "Sven", "Tara", "Uma", "Vik", "Wren", "Yara", "Zeb"]
LAST = ["Abbott", "Bauer", "Cruz", "Dahl", "Eze", "Fong", "Grieve", "Holm", "Iqbal", "Jansen", "Kerr",
        "Lund", "Moreau", "Nakai", "Ortiz", "Pryce", "Quade", "Rask", "Soto", "Thorne", "Ueda", "Varga",
        "Weiss", "Yilmaz", "Zane"]
COMPANY = ["Alder", "Brook", "Cobalt", "Delta", "Ember", "Fjord", "Granite", "Harbor", "Iris", "Juniper",
           "Kestrel", "Linden", "Meridian", "Northwind", "Onyx", "Pioneer", "Quarry", "Ridge", "Summit",
           "Tidal", "Umber", "Vale", "Willow", "Yew", "Zenith"]
SUFFIX = ["Group", "Partners", "Logistics", "Energy", "Foods", "Bank", "Insurance", "Retail", "Media", "Labs"]
TOPIC = ["CRM rollout", "Payroll consolidation", "Warehouse analytics", "Pricing engine", "Fraud scoring",
         "Mobile app refresh", "Supplier portal", "Forecasting model", "Identity overhaul", "Search revamp",
         "Claims automation", "Network audit", "Data platform", "Checkout redesign", "Field service tooling"]
STREAM = ["Discovery", "Integration", "Testing", "Rollout", "Training", "Reporting", "Security review",
          "Vendor management", "Change management", "Performance tuning"]

# Filler first, so the head of an export is filler too.
people = sorted({f"{f} {l}" for f in FIRST for l in LAST})
rng.shuffle(people)
actors = []
for i, name in enumerate(people[:600] * 3):
    slug = f"a{i:04d}"
    node("Actor", slug=slug, display=f"{name} {i // 600 + 1}" if i >= 600 else name,
         kind=rng.choice(["staff", "staff", "contractor", "client_contact"]))
    actors.append(slug)
orgs = []
for i in range(400):
    slug = f"o{i:03d}"
    node("Org", slug=slug, legal_name=f"{COMPANY[i % 25]} {SUFFIX[(i // 25) % 10]} {i // 250 + 1}")
    orgs.append(slug)
engagements = []
for i in range(1200):
    slug = f"e{i:04d}"
    org = orgs[i % 400]
    # each org's first engagement is live, so every filler client has live work
    phase = "live" if i < 400 else rng.choice(["scoping", "live", "wound_down"])
    node("Engagement", slug=slug, label=f"{TOPIC[i % 15]} {i}", phase=phase)
    edge("Funds", org, slug)
    engagements.append((slug, phase))
for i in range(600):
    slug = f"w{i:03d}"
    node("Workstream", slug=slug, label=f"{STREAM[i % 10]} {i}")
    edge("Within", slug, engagements[i * 2][0])
    edge("Steers", actors[rng.randrange(len(actors))], slug)
live_load = {}
for i in range(3000):
    actor = actors[rng.randrange(len(actors))]
    eng, phase = engagements[rng.randrange(len(engagements))]
    pct = rng.choice([10, 20, 30, 40])
    ended = rng.random() < 0.3
    if phase == "live" and not ended:
        if live_load.get(actor, 0) + pct > 80:
            continue
        live_load[actor] = live_load.get(actor, 0) + pct
    edge("Staffed", actor, eng, pct=pct, **({"ended": "2026-06-30"} if ended else {}))

# The records the questions are about.
for s, d, k in [("dana", "Dana Whitfield", "staff"), ("kofi", "Kofi Mensah", "staff"),
                ("priya", "Priya Raman", "staff"), ("tom", "Tom Okafor", "contractor"),
                ("lena", "Lena Vogt", "staff"), ("mara", "Mara Quist", "client_contact")]:
    node("Actor", slug=s, display=d, kind=k)
for s, n in [("acme", "Acme Freight Ltd"), ("borealis", "Borealis Health"), ("cinder", "Cinder Mutual")]:
    node("Org", slug=s, legal_name=n)
for s, label, phase in [("billing", "Billing platform migration", "live"),
                        ("retention", "Data retention programme", "live"),
                        ("claims", "Claims intake redesign", "wound_down"), ("pricing", "Pricing review", "scoping")]:
    node("Engagement", slug=s, label=label, phase=phase)
for s, label in [("ws-policy", "Retention policy"), ("ws-archive", "Cold archive build"),
                 ("ws-cutover", "Billing cutover")]:
    node("Workstream", slug=s, label=label)
for a, e, pct, ended in [("dana", "billing", 60, None), ("kofi", "billing", 40, None),
                         ("priya", "billing", 50, "2026-08-31"), ("tom", "billing", 50, "2026-07-15"),
                         ("kofi", "retention", 50, None), ("lena", "retention", 80, None),
                         ("dana", "retention", 20, None), ("priya", "claims", 100, "2026-10-01"),
                         ("priya", "pricing", 20, None)]:
    edge("Staffed", a, e, pct=pct, **({"ended": ended} if ended else {}))
for o, e in [("acme", "billing"), ("borealis", "retention"), ("cinder", "claims"), ("acme", "pricing")]:
    edge("Funds", o, e)
for a, w in [("lena", "ws-policy"), ("kofi", "ws-archive"), ("dana", "ws-cutover")]:
    edge("Steers", a, w)
for w, e in [("ws-policy", "retention"), ("ws-archive", "retention"), ("ws-cutover", "billing")]:
    edge("Within", w, e)

print("".join(json.dumps(r) + "\n" for r in rows), end="")
