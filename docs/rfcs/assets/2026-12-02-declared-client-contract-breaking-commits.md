# The 19 `!` commit subjects in v0.14.0..v0.17.1

Evidence for the RFC [Declared client contract](../2026-12-02-declared-client-contract.md). It
counts commit subjects that carry the conventional-commit breaking marker `!`; it does not count behavioural HTTP
breaks. Reproduce:

```sh
git log --format='%h %s' v0.14.0..v0.17.1 | grep -E '^[0-9a-f]+ [a-z]+(\([^)]*\))?!:'
```

(`v0.14.0` is `60bfd19db780fdff3a5178f959c1204143420114`, `v0.17.1` is `5b40a68fc0b29c664b8bc63eae31b2757b0f0f23`. The
`HTTP_API_CONTRACT` constant reads `"0.14"` at `v0.14.0`, `v0.15.0`, `v0.16.0`, `v0.17.0` and `v0.17.1`.)

"First release" is the earliest `v0.1x.y` tag containing the commit. "openapi.json" is whether that commit changed
`openapi.json` (`git show --name-only`). "Surface" is my reading of the subject, in the changelog surface vocabulary of the
RFC plus `mcp` and `bench` (surfaces the RFC does not declare an identity for); `unknown` where the subject does not say.
It was not checked against each diff, except where the column says so.

| Commit | First release | openapi.json | Surface (from the subject) | Subject |
|---|---|---|---|---|
| `dac660fb8` | v0.15.0 | no | operator logs; not wire | log an unknown publication's graph commit as its own field (#1124) |
| `99b2d1651` | v0.15.0 | no | cli | align organization commands with provider authority (#1179) |
| `118161dda` | v0.15.0 | no | cli | select explicit organization role sets (#1200) |
| `1a3e7ed09` | v0.15.0 | no | mcp | one query tool, and every tool listed under policy (#1207) |
| `d88f9773a` | v0.15.0 | no | pg / write validation | enforce `@card` minimums for every written source node (#1212) |
| `519ae0180` | v0.15.0 | no | pg | refuse a body-level `@unique` on a list or vector property (#1306) |
| `d0b9af44e` | v0.16.0 | no | unknown (engine `optimize`; HTTP exposure not determined from the subject) | bound optimize runs and report each table's outcome (#1275) |
| `c8dcb3152` | v0.16.0 | no | policy | deny reads on graphs without a policy |
| `adf024b7e` | v0.16.0 | no | policy / auth | reserve the `principal:` actor prefix for signed identities (#1323) |
| `259f6acb5` | v0.16.0 | no | operator configuration | refuse a bearer-tokens file other accounts can write (#1324) |
| `a135e92c6` | v0.16.0 | no | http (server behaviour) | cap request settings at the server's resource budgets (#1327) |
| `35b046ddb` | v0.16.0 | no | cli | remove the `repair` command (#1372) |
| `54ced5d3f` | v0.16.0 | no | cli (policy) | direct writes to a cluster graph obey its applied policy (#1423) |
| `5a1ec4588` | v0.16.0 | no | bench | interleave `--at` refs per scenario and read several catalogs (#1439) |
| `84dbead88` | v0.17.0 | **yes** | storage_format and http | replace branch ref files with entries of main's catalog (#1504). Its `openapi.json` change makes `BranchDetailOutput.head` and `updated_at` nullable (checked: v0.16.0 and v0.17.0 schemas) |
| `d3a354e79` | v0.17.0 | **yes** | http | graphs lists the graphs the caller can read (#1544). Adds `GraphDiscoveryOutput.actor_id`, `client_id`, `visibility` and `GraphVisibility` (checked) |
| `8c5287ed2` | v0.17.0 | no | mcp | a read budget for MCP results, a setup link, GQ guide links (#1526) |
| `60f4c911a` | v0.17.1 | no | storage_format / configuration | refuse an `s3://` root whose key the storage layer spells another way (#1556) |
| `1bab6d2cf` | v0.17.1 | **yes** | http | revert of #1544: restore graph discovery for admitted identities (#1562). Removes the three properties and the schema #1544 added (checked) |

**Reading.** Of 19 subjects, 3 changed `openapi.json`. Two of those (#1544 and its revert #1562) cancel on the elements they
added; #1504's nullability change is a shape change to a schema that did not exist at `v0.14.0`. The others are CLI, policy,
MCP, schema, storage and operator behaviour. The count therefore supports "the contract number does not track what
`!` commits changed", and does not by itself support "19 behavioural HTTP breaks".
