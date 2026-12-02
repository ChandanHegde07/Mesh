# Mesh QA Test Cases

| ID | Scenario | Steps | Expected result | Automated evidence |
|---|---|---|---|---|
| MESH-CONN-001 | Establish a peer | Start A and B; connect A to B | Both report one active peer | `TestNodeConnections` |
| MESH-CONN-002 | Reject self-dial | Start A; connect A to A's address | Call fails; A has zero peers | `TestConnectRejectsSelfDial` |
| MESH-CONN-003 | Reject non-Mesh endpoint | Connect A to a TCP listener that closes without `hello` | Call fails promptly; no peer is registered | `TestConnectReturnsWhenPeerNeverGreets` |
| MESH-MSG-001 | Deliver a multi-hop payload | Build A—B—C; send A to C | C receives source A and expected payload | `TestMultiHopDelivery` |
| MESH-REC-001 | Recover route after failure | Build diamond A-B-D / A-C-D; stop B; send A to D | Route switches through C and D receives payload | `TestRouteRecovery` |
| MESH-PROT-001 | Handle malformed frames | Supply arbitrary JSON-like bytes to decoder | No panic or crash | `FuzzFrameDecoding` |
| MESH-BENCH-001 | Generate valid topology | Generate supported topologies | Connected graph without self-loops | benchmark topology tests |
| MESH-QUAL-001 | Detect concurrency regressions | Run all tests with race detector | No data-race report | `go test -race ./...` |

Manual exploratory checks: use the CLI to form a small ring, inspect `peers`, `status`, and `routes`, then stop one non-cut node and verify traffic selects the surviving path after convergence.
