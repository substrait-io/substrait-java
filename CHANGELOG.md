Release Notes
---

## [0.110.0](https://github.com/substrait-io/substrait-java/compare/v0.109.0...v0.110.0) (2026-12-20)

### ⚠ BREAKING CHANGES

* **core:** The resolve(String) family of methods has been removed.
* **core:** SimpleExtension.Function.name() and urn() no longer default to an empty string. Builders must set both.
* **core:** SimpleExtension.URN_LOCATOR_KEY is renamed to SimpleExtension.URN_ATTRIBUTE_KEY.
* **core:** In YAML extensions, the name, urn or metadata fields on impls are now rejected as they are only valid on functions, not impls.

### Features

* **core:** build extension function impls during deserialization ([#1480](https://github.com/substrait-io/substrait-java/issues/1480)) ([ae51815](https://github.com/substrait-io/substrait-java/commit/ae51815faded2302935cd837d4a218fa4096dc80))
* **isthmus:** convert exchange relations to and from Calcite ([#1426](https://github.com/substrait-io/substrait-java/issues/1426)) ([f76361d](https://github.com/substrait-io/substrait-java/commit/f76361de67e47d595714301c279359f7d5e01daf))
* **isthmus:** convert the uuid type and literal to and from Calcite ([#1488](https://github.com/substrait-io/substrait-java/issues/1488)) ([8eacab2](https://github.com/substrait-io/substrait-java/commit/8eacab2dcb4f2d24820448d3f38a7cc120d64424))

### Bug Fixes

* **core:** include type URNs when reporting failed extension lookups ([#1482](https://github.com/substrait-io/substrait-java/issues/1482)) ([93837b3](https://github.com/substrait-io/substrait-java/commit/93837b38f819c7d1bfdf7032dbce6e7c9bb3b98d))

## [0.109.0](https://github.com/substrait-io/substrait-java/compare/v0.108.1...v0.109.0) (2026-12-13)

### ⚠ BREAKING CHANGES

* **core:** subtract:ptstz_iyear has been removed from the core catalog. Use subtract:ptstz_iyear_str instead.
* **core:** between:any_any_any now returns false rather than null when a non-null bound rules out a match.

### Features

* **core:** bump substrait to v0.110.0 ([#1478](https://github.com/substrait-io/substrait-java/issues/1478)) ([1dcadf3](https://github.com/substrait-io/substrait-java/commit/1dcadf3be9d425d4592edefbc21292aee0c954c2))

## [0.108.1](https://github.com/substrait-io/substrait-java/compare/v0.108.0...v0.108.1) (2026-11-22)

### Bug Fixes

* **spark:** list the functions the dialect generator dropped ([#1461](https://github.com/substrait-io/substrait-java/issues/1461)) ([2b5c71e](https://github.com/substrait-io/substrait-java/commit/2b5c71e0bbaefce5ee2ed0014f917d777252bcbe))

## [0.108.0](https://github.com/substrait-io/substrait-java/compare/v0.107.1...v0.108.0) (2026-11-15)

### ⚠ BREAKING CHANGES

* **core:** constructing or deserializing a VarCharLiteral whose
value exceeds its declared length now throws IllegalArgumentException.

### Bug Fixes

* **core:** reject varchar literals exceeding their declared length ([#1447](https://github.com/substrait-io/substrait-java/issues/1447)) ([d0fa78c](https://github.com/substrait-io/substrait-java/commit/d0fa78c094518415c9d0cbd3118ee01ac878692f))

## [0.107.1](https://github.com/substrait-io/substrait-java/compare/v0.107.0...v0.107.1) (2026-11-01)

### Bug Fixes

* **spark:** create QueryExecution via SessionState.executePlan ([#1432](https://github.com/substrait-io/substrait-java/issues/1432)) ([ac2ee60](https://github.com/substrait-io/substrait-java/commit/ac2ee60c18bcd5f8242e7537b8e1497184502647))

## [0.107.0](https://github.com/substrait-io/substrait-java/compare/v0.106.0...v0.107.0) (2026-10-18)

### ⚠ BREAKING CHANGES

* **core:** `avg` over a decimal resolves to a nullable
`DECIMAL?<38,S>`, and plans or extended expressions whose expressions
nest deeper than 100 protobuf levels are now serialized with detached
expression subtrees, which consumers older than spec v0.105.0 cannot
read. `ProtoPlanConverter` now rejects a bare-relation `PlanRel` with
`IllegalArgumentException` instead of `UnsupportedOperationException`.
* **core:** return type expressions in extension YAMLs are parsed
with `!` binding tighter than `AND` and `OR`, and with `? :` grouping to
the right, which changes the result of user-defined expressions that
relied on the previous binding.
* **isthmus:** Unsafe array access operators (`OFFSET`, `ORDINAL`) now
fail conversion. Safe accesses such as `a[0]`, negative indexes, NULL
indexes, and indexes of 2^31 or more now return null; invalid indexes
are no longer copied or narrowed into a potentially valid list offset.
`SAFE_OFFSET` remains zero-based. Callers must handle unsupported unsafe
operators and remove workarounds that depended on the previous
invalid-index behavior.

### Features

* **core:** bump substrait to v0.104.0 ([#1404](https://github.com/substrait-io/substrait-java/issues/1404)) ([1948a86](https://github.com/substrait-io/substrait-java/commit/1948a86b700134ff037e1381806c6f5cc9c0eb6f))
* **core:** bump substrait to v0.105.0 ([#1415](https://github.com/substrait-io/substrait-java/issues/1415)) ([be851a8](https://github.com/substrait-io/substrait-java/commit/be851a8452ccf475c3a30cc8ccb0b9c366670c89))

### Bug Fixes

* **isthmus:** translate array indexes correctly ([#1261](https://github.com/substrait-io/substrait-java/issues/1261)) ([af247e6](https://github.com/substrait-io/substrait-java/commit/af247e68cf2b68d0235cc66f8e0a1c2de533727c))

## [0.106.0](https://github.com/substrait-io/substrait-java/compare/v0.105.0...v0.106.0) (2026-10-11)

### ⚠ BREAKING CHANGES

* **isthmus:** Unsupported unary preferences are rejected. Export
names SILENT for integer negate/abs and NAN for FP64 asin/acos.
Consumers without those policies must reject these plans. Undeclared
values fail even with a supported fallback.
* **isthmus:** Unsupported floating-point preferences are rejected.
Exported arithmetic calls gain rounding=TIE_TO_EVEN; divide also gains
on_domain_error=NAN. Consumers without those policies must reject these
plans. Undeclared values fail even with a supported fallback.
* **isthmus:** Unsupported decimal preferences are rejected. Export
names SILENT explicitly, so consumers supporting only ERROR must reject
these plans. Undeclared values fail even with a supported fallback.
* **isthmus:** Unsupported integer preferences are rejected. Export
adds single-value arithmetic options, except overflow on plain i8/i16
operators. Consumers without those policies must reject these plans.
Undeclared values fail even with a supported fallback.
* **isthmus:** Default SQL-to-Substrait conversion rejects
CONTAINS_SUBSTR, and default Substrait-to-Calcite conversion rejects
contains. Provide a semantics-preserving custom mapping if these
functions are needed.
* **isthmus:** Unsupported preferences, including INITCAP charsets,
fail import. Explicit export options may require consumers to reject the
invocation.
* **isthmus:** UPDATE conversion now throws
UnsupportedOperationException for input pipelines it cannot preserve,
including target scans with incompatible row types or correlation
bindings that cannot be transferred safely. Callers must handle the
unsupported conversion instead of relying on the previous output, which
could discard selection conditions, retain unresolved outer references,
or change how often nondeterministic expressions run.
* Mandatory read and post-join filters are now enforced
by Calcite and Spark conversion. Post-join field references are decoded
against the join's direct output before emit, rather than concatenated
inputs. Regenerate plans that reference removed semi/anti input columns
or use concatenated-input indices for right-oriented joins; outer-join
references now retain their nullable output types.
* **core:** All five helpers (min, max, avg, sum, and sum0) now
derive output types from the supplied extension catalog, so custom
catalog return declarations can change the result schema. With the
default catalog, SUM over i8/i16/i32 or fp32 now reports the wider type,
and floating-point SUM0 reports fp64 instead of i64. Callers that depend
on the previous output schemas must use the returned types. The
sum0(Rel, int) overload now emits sum0 with its required result type
instead of sum with a nullable result. The Spark module currently lacks
a sum0 mapping, so plans using this overload cannot be converted to
Spark until that mapping is added.
* **core:** CustomComparison.of(int), getCustomFunctionReference(),
the generated customFunctionReference(int) builder method, and
withCustomFunctionReference(int) are replaced by
of(ScalarFunctionVariant), getDeclaration(),
declaration(ScalarFunctionVariant), and
withDeclaration(ScalarFunctionVariant). Supply the comparator
declaration from your extension collection instead of a plan-local
integer anchor. Input comparator anchors must resolve through the plan's
extension declarations to a scalar function in the configured extension
collection. Earlier output could omit or misassign comparison
declarations; affected plans must be repaired or regenerated. Invalid
comparator arity and non-boolean returns now fail during construction.
* **spark:** Spark 3.4 conversion rejects partition predicates on
differently cased overlapping file and partition columns when Spark can
prune using partition values that differ from its output values. Full
reads and safe projections remain supported. Resolve the schema
collision before converting affected filters.
* **core:** `ExpandFieldType.CONSTANT_FIELD` is renamed to
`CONSISTENT_FIELD`, and building a `SupportedRelation` for an extension
relation without message types now throws `IllegalArgumentException`.
* **isthmus:** Plain CREATE TABLE AS SELECT now emits ERROR_IF_EXISTS
and CREATE TABLE IF NOT EXISTS emits IGNORE_IF_EXISTS instead of
REPLACE_IF_EXISTS. Older Isthmus readers that accept only
replacement-mode CTAS cannot read these plans. CREATE OR REPLACE TABLE
IF NOT EXISTS is now rejected. Callers requiring replacement must
request it explicitly.
* **spark:** Spark write conversion now rejects partitioned or
bucketed V1 file/Hive commands, non-append filesystem save modes,
incoming file UPDATE, MODIFIED_RECORDS output, and legacy filesystem
INSERT plans with non-append create modes. Execute unsupported writes
directly in Spark. Replay legacy APPEND_IF_EXISTS payloads only when
their targets are known to be unpartitioned and unbucketed.

### Features

* **core:** bump substrait to v0.103.0 ([#1351](https://github.com/substrait-io/substrait-java/issues/1351)) ([2a8c9b0](https://github.com/substrait-io/substrait-java/commit/2a8c9b04ea360eb7c7686fbe9309f63ef6f252e9))
* **core:** bump substrait to v0.103.1 ([#1387](https://github.com/substrait-io/substrait-java/issues/1387)) ([81a9dee](https://github.com/substrait-io/substrait-java/commit/81a9dee06772b4e7ec30f4eba028761d02b7d661)), closes [#1307](https://github.com/substrait-io/substrait-java/issues/1307)

### Bug Fixes

* **core:** correct SUM and SUM0 helper results ([#1262](https://github.com/substrait-io/substrait-java/issues/1262)) ([8d91988](https://github.com/substrait-io/substrait-java/commit/8d919885ea20dd59f02c6e90da33858ad791f1db))
* **core:** make Util.memoize thread-safe ([#1406](https://github.com/substrait-io/substrait-java/issues/1406)) ([9042fea](https://github.com/substrait-io/substrait-java/commit/9042fea295dd2c420717759688a7c269b5a65d43)), closes [#1389](https://github.com/substrait-io/substrait-java/issues/1389)
* **core:** preserve custom comparison function identity ([#1267](https://github.com/substrait-io/substrait-java/issues/1267)) ([c1e3767](https://github.com/substrait-io/substrait-java/commit/c1e37674ad321484975841f962b0d753680fa720))
* **core:** preserve extended aggregate sorts and options ([#1264](https://github.com/substrait-io/substrait-java/issues/1264)) ([fc6588c](https://github.com/substrait-io/substrait-java/commit/fc6588cf43233000962d32680d388ac63d8aa7c2))
* **core:** retain reference scope during dereference ([#1268](https://github.com/substrait-io/substrait-java/issues/1268)) ([ca8315b](https://github.com/substrait-io/substrait-java/commit/ca8315b5efb17846ec1b6541855ccbdf344bcd7f))
* **isthmus:** honor decimal arithmetic overflow options ([#1393](https://github.com/substrait-io/substrait-java/issues/1393)) ([c9be8a4](https://github.com/substrait-io/substrait-java/commit/c9be8a42c39c2783470b6ff8bd130cab90a5f4d0))
* **isthmus:** honor floating-point arithmetic options ([#1394](https://github.com/substrait-io/substrait-java/issues/1394)) ([73232c3](https://github.com/substrait-io/substrait-java/commit/73232c344730624cedb462ba528319a76dcb2fb3))
* **isthmus:** honor signed integer arithmetic options ([#1392](https://github.com/substrait-io/substrait-java/issues/1392)) ([bc9ad04](https://github.com/substrait-io/substrait-java/commit/bc9ad04d91e0b264d15a12c00974d28915056a6b))
* **isthmus:** preserve CTAS creation policies ([#1266](https://github.com/substrait-io/substrait-java/issues/1266)) ([d05cd6b](https://github.com/substrait-io/substrait-java/commit/d05cd6bcaaaa23ea78112d4af25ab8866187c96f))
* **isthmus:** preserve supported string function options ([#1390](https://github.com/substrait-io/substrait-java/issues/1390)) ([0d3f1a1](https://github.com/substrait-io/substrait-java/commit/0d3f1a1b7188ab40c2c0000c77d6f0d2c76e20c8))
* **isthmus:** preserve UPDATE predicates ([#1259](https://github.com/substrait-io/substrait-java/issues/1259)) ([eb8d3f7](https://github.com/substrait-io/substrait-java/commit/eb8d3f73dfa70f47b6fe8fa9958a762eceabe93e))
* **isthmus:** preserve update targets in nested schemas ([#1265](https://github.com/substrait-io/substrait-java/issues/1265)) ([c130b20](https://github.com/substrait-io/substrait-java/commit/c130b200fd8c5a3fab059a4489ead7938fa0f965))
* **isthmus:** quote dynamic function identifiers when needed ([#1403](https://github.com/substrait-io/substrait-java/issues/1403)) ([5277678](https://github.com/substrait-io/substrait-java/commit/52776789b544a00ddb98e392d1c0a054461015fb))
* **isthmus:** remove the lossy contains mapping ([#1391](https://github.com/substrait-io/substrait-java/issues/1391)) ([aeba8e0](https://github.com/substrait-io/substrait-java/commit/aeba8e052400f1e11e4b152c2ae25f6ce6af9de4))
* **isthmus:** restore bidirectional sqrt mapping ([#1396](https://github.com/substrait-io/substrait-java/issues/1396)) ([2df13ea](https://github.com/substrait-io/substrait-java/commit/2df13eaed19264e0a0767e84a607fb56c03fe2ca))
* **isthmus:** validate unary arithmetic option preferences ([#1395](https://github.com/substrait-io/substrait-java/issues/1395)) ([c3def2c](https://github.com/substrait-io/substrait-java/commit/c3def2ca61f45cbce84530b329a11da22381f177))
* preserve mandatory read and post-join filters ([#1260](https://github.com/substrait-io/substrait-java/issues/1260)) ([b7fcde5](https://github.com/substrait-io/substrait-java/commit/b7fcde5ca5742b8d6384117769ec3d51f1d05fe7))
* **spark:** preserve aggregate outputs in projections ([#1263](https://github.com/substrait-io/substrait-java/issues/1263)) ([2ce688f](https://github.com/substrait-io/substrait-java/commit/2ce688f2d902521e40727f7dc40379de20be1105))
* **spark:** preserve partition values in file scans ([#1270](https://github.com/substrait-io/substrait-java/issues/1270)) ([c51fd20](https://github.com/substrait-io/substrait-java/commit/c51fd2045ec93a26b339cac6f4eb34a0eecbf3b3))
* **spark:** reject lossy write conversions ([#1269](https://github.com/substrait-io/substrait-java/issues/1269)) ([72e902e](https://github.com/substrait-io/substrait-java/commit/72e902e0f3d75fd8a449c11870ab6a5303150274))

## [0.105.0](https://github.com/substrait-io/substrait-java/compare/v0.104.0...v0.105.0) (2026-10-04)

### ⚠ BREAKING CHANGES

* **isthmus:** Consumers must handle added datetime casts. Conversion
rejects DATE arithmetic with non-literal sub-day intervals, unsupported
timestamp precision, and literal widening overflow.
* **core:** `RelCopyOnWriteVisitor.visitComparisonJoinKey` now
takes the record types of the join's two sides alongside the key, so an
override must adopt the new signature. A rewrite that leaves a field
reference unable to resolve against its input no longer throws from
inside the visitor; it returns a plan in which that reference keeps its
stale type, so callers relying on that exception as a validation signal
must validate separately. A visitor instance now carries the scope of
the traversal it is running, so a single instance can no longer visit
several relation trees concurrently; sequential reuse is unaffected. An
override of `ExpressionCopyOnWriteVisitor.visit(FieldReference)` now
also applies to a `ScatterExchange`'s fields and a `ComparisonJoinKey`'s
sides, and rewriting one of those to anything other than a field
reference throws `IllegalStateException`.
* **isthmus:** isthmus types SUM, SUM0, AVG and decimal + - * / % as
the extensions declare them: an integer SUM or SUM0 is BIGINT, a
floating-point one DOUBLE, and a decimal SUM, SUM0 or AVG is DECIMAL(38,
s); STDDEV_* and VAR_* over a decimal become DECIMAL(38, s) as well. A
decimal result above precision 38 now gives up scale, so DECIMAL(38,20)
* DECIMAL(38,20) is DECIMAL(38,6) rather than DECIMAL(38,38). Cast the
results where code relies on the previous types.
* **isthmus:** calls converted from Calcite get different operand
casts, and some bind another variant, for example `concat:str` for `c ||
c` over chars and `like:str_str` for `LIKE` over an unbounded varchar.
Consumers matching the old shape have to accept the new ones.
* **isthmus:** a `NamedScan` carrying a projection now converts to
Calcite with the mask applied, where it used to convert with the mask
dropped and give a tree whose columns were not the relation's. A
`VirtualTableScan` carrying one converts as well, where it used to be
refused. A `NamedScan` whose mask selects inside a column now throws
`UnsupportedOperationException`, where that projection used to be
dropped in silence along with the rest. To convert such a plan, have the
mask select the whole column: isthmus refuses a nested field reference
in a `ProjectRel` above the read as well, so neither place can prune
inside a column.
* **core:** `Expression.SortField.direction()` now returns
`Optional<SortDirection>` instead of `SortDirection`. `direction()` is
empty exactly when `comparisonFunction()` is set, so handle that case
instead of calling `get()` directly.
* **core:** Function.resolveType now checks container argument
shapes and shared parameter constraints even when the return type is
concrete. Calls that previously derived a type despite invalid arguments
can now fail. Among them is index_in(i32, list<i32?>), whose value and
element bind any1 with different nullability. Pass Type.Func for
function arguments and use types that satisfy the declared shapes and
parameter constraints.
* **isthmus:** precision_time, precision_timestamp and
precision_timestamp_tz convert up to nanoseconds, so plans that were
refused now convert and TIME(9) or TIMESTAMP(9) can appear where the
type system allowed at most 6. A TIMESTAMP(9) column compared with a
literal outside 1677-2262 no longer converts. A precision_timestamp
outside years 0000-9999 no longer converts to Calcite.
* **isthmus:** Substrait-to-Calcite conversion keeps a struct field's
declared nullability, so a required field inside a nullable struct stays
NOT NULL. `SchemaCollector` gives a table a NOT NULL row type.
* **isthmus:** The grouping-set index produced by Substrait-to-Calcite
* **isthmus:** with more than one table, a column of any table after
the first gets its index in `base_schema`. With `A (A1, A2, A3)` and `B
(B1, B2)`, `B2` is field 4, not 1. This includes the repeatable
`-c/--create` CLI option.

### Features

* **core:** derive container return types from nested argument bindings ([#1289](https://github.com/substrait-io/substrait-java/issues/1289)) ([c198b76](https://github.com/substrait-io/substrait-java/commit/c198b76ac7457991fe26488685cd4e2234e7e02a))
* **core:** support comparison_function_reference in SortField ([#1342](https://github.com/substrait-io/substrait-java/issues/1342)) ([50f8268](https://github.com/substrait-io/substrait-java/commit/50f82687c527a1717ef73c9d8a28e92e8d7a7aa1))

### Bug Fixes

* **core:** re-derive field reference types when copy-on-write replaces a relation ([#1061](https://github.com/substrait-io/substrait-java/issues/1061)) ([bba143b](https://github.com/substrait-io/substrait-java/commit/bba143b26f20b8b394b639292a5a48471ba98669))
* **isthmus:** apply the projection a read relation carries ([#1280](https://github.com/substrait-io/substrait-java/issues/1280)) ([cd1f301](https://github.com/substrait-io/substrait-java/commit/cd1f3014b3e4eef4e5f9afa6201017fe58c3e31d))
* **isthmus:** cast operands until the function's declaration binds them ([#1348](https://github.com/substrait-io/substrait-java/issues/1348)) ([bac6b43](https://github.com/substrait-io/substrait-java/commit/bac6b43c2024d1a05739f2fd1312db4a55a60944))
* **isthmus:** convert precision_time and precision_timestamp up to nanoseconds ([#1318](https://github.com/substrait-io/substrait-java/issues/1318)) ([3a6c248](https://github.com/substrait-io/substrait-java/commit/3a6c248b64f1d5b2529227d132a483f634aea60b))
* **isthmus:** derive SUM, AVG and decimal arithmetic types as the extensions declare ([#1347](https://github.com/substrait-io/substrait-java/issues/1347)) ([3f1bb3e](https://github.com/substrait-io/substrait-java/commit/3f1bb3e3360aeee2f37c67ca8ed21751c4e47120))
* **isthmus:** index extended expression fields against the combined schema ([#1286](https://github.com/substrait-io/substrait-java/issues/1286)) ([7113cfd](https://github.com/substrait-io/substrait-java/commit/7113cfdc7b7ac1294212f3bc1e626b6d4bf831a1))
* **isthmus:** keep a struct's declared field nullability in Calcite ([#1317](https://github.com/substrait-io/substrait-java/issues/1317)) ([4bb0297](https://github.com/substrait-io/substrait-java/commit/4bb029742c09aaf77be5a5d28addf4008f48294e))
* **isthmus:** preserve grouping-set indices through Calcite conversion ([#1287](https://github.com/substrait-io/substrait-java/issues/1287)) ([4d21734](https://github.com/substrait-io/substrait-java/commit/4d21734da039a6a048b8e06759527a64b544eb78)), closes [#1162](https://github.com/substrait-io/substrait-java/issues/1162)
* **isthmus:** write the output type the datetime extension declares ([#1346](https://github.com/substrait-io/substrait-java/issues/1346)) ([bc050d3](https://github.com/substrait-io/substrait-java/commit/bc050d377e893a7b565ce0cc4bf0dd4771666a68))

## [0.104.0](https://github.com/substrait-io/substrait-java/compare/v0.103.0...v0.104.0) (2026-09-27)

### ⚠ BREAKING CHANGES

* **isthmus:** a RANGE window's negative decimal or floating-point
offset, previously converted with its sign and bound label unchanged, is
now mirrored to the opposite bound with its positive magnitude, matching
the existing integral behavior. A zero-valued decimal or floating-point
offset, previously left as Preceding/Following{0}, now converts to
CurrentRow. Both match the existing integral behavior.
* **spark:** `io.substrait.spark.utils.Dialect`, `SupportedType`,
`TypeMetadata`, `FunctionMetadata` and `SupportedFunction` are removed;
the dialect is modelled by `io.substrait.dialect.Dialect` and friends.
`DialectGenerator.generate()` returns `io.substrait.dialect.Dialect`,
and the `DialectGenerator` class now takes the scalar, aggregate and
window function collections it generates from.
* **isthmus:** `SqlToSubstrait` now throws
`UnsupportedOperationException` when a `RANGE` window's integral offset
cannot be retyped to the ordering column's type (out of range, past a
decimal's precision, an FP round-trip that doesn't survive, or an
ordering type with no integral form at all — the one a temporal ordering
column hits). It previously converted successfully but produced a
type-mismatched, already spec-invalid `offset_expr`.
* **core:** a ConsistentPartitionWindow or WindowFunctionInvocation
with a RANGE bound's Preceding or Following side now requires exactly
one, non-CLUSTERED ordering expression. A plan that
previously built or parsed with zero, multiple, or a CLUSTERED ordering
expression in that position now throws IllegalArgumentException.

### Features

* **core:** evaluate return-type programs and inline arithmetic ([#1288](https://github.com/substrait-io/substrait-java/issues/1288)) ([cf581f4](https://github.com/substrait-io/substrait-java/commit/cf581f49a59860fee52733d2d5dbfe6c30a5b83a))

### Bug Fixes

* **core:** require exactly one ordering expression for RANGE window bounds ([#1205](https://github.com/substrait-io/substrait-java/issues/1205)) ([06a5feb](https://github.com/substrait-io/substrait-java/commit/06a5feba02548e6b44a93f09fa0776c4a4f071e9))
* **isthmus:** mirror negative and normalize zero decimal and floating-point RANGE offsets ([#1309](https://github.com/substrait-io/substrait-java/issues/1309)) ([ade72bc](https://github.com/substrait-io/substrait-java/commit/ade72bc2a7b0ddec759eaa3a256d486467ba2087))
* **isthmus:** reject RANGE offsets that cannot be retyped to the ordering column ([#1206](https://github.com/substrait-io/substrait-java/issues/1206)) ([615d6f2](https://github.com/substrait-io/substrait-java/commit/615d6f21ddf519765e63b076e876d6ea49c3b966))
* **spark:** derive the dialect from core's model and the runtime's functions ([#1133](https://github.com/substrait-io/substrait-java/issues/1133)) ([aacec8d](https://github.com/substrait-io/substrait-java/commit/aacec8dbde9093b9870372ffd9066ea574410451))

## [0.103.0](https://github.com/substrait-io/substrait-java/compare/v0.102.0...v0.103.0) (2026-09-06)

### ⚠ BREAKING CHANGES

* **isthmus:** - Substrait to Calcite: a virtual table whose rows are not all literals
now converts to `io.substrait.isthmus.calcite.rel.VirtualTable` instead
of a `UNION ALL` of single-row projections over an empty table. Code
that hands the tree to something knowing only Calcite's own relations
can expand it with
`io.substrait.isthmus.calcite.rel.rules.VirtualTableExpansionRule`,
which is one-way: converting the expansion back to Substrait gives that
union, not the virtual table.
- Calcite to Substrait: where a row's value carries a type its column does
not declare - a computed value inside a nullable struct, Calcite having
made the struct's fields nullable while the expression keeps its own -
converting the table back now throws an `UnsupportedOperationException`
naming the value and both types. It used to produce the `UNION ALL`
above, which is the shape this release stops producing, so there is no
way to keep the old output; whether the spec permits the mismatch at all
is being settled in substrait-io/substrait#1211.
* **core:** a plan carrying an `Expand`, an `ExtensionWrite`, a
`NamedDdl` or an `ExtensionDdl` below a `ConsistentPartitionWindow` now
throws `UnsupportedOperationException` from
`io.substrait.relation.RelCopyOnWriteVisitor`, which used to stop above
those relations and return quietly. Those four visits refuse rather than
descend, so a consumer needing such a plan rewritten has to override
them; `OuterReferenceConverter` runs this visitor, which makes the throw
reachable without naming the class. Rewrites that belong below a window
relation, or that touch only a `MultiBucketExchange`'s expression, now
take effect instead of being discarded.
* **isthmus:** an aggregate whose grouping sets do not first mention its fields in ascending order now converts with its grouping columns in the order the relation declares them, in both directions. For the sets `{0, 3}` and `{1, 2}`, converting the relation to Calcite emits fields 0, 3, 1, 2 rather than 0, 1, 2, 3, and converting the Calcite aggregate back gives the emit mapping `[0, 2, 3, 1]` rather than `[0, 1, 2, 3]`.
* **isthmus:** `TypeConverter.toCalcite` now throws `IllegalArgumentException` where it previously returned a quietly narrowed type. It throws for:

- a declared length the given type factory cannot hold;
- a negative length, which a factory running without assertions accepted as a type of that width;
- a decimal precision the given factory cannot hold, or a negative one;
- a decimal scale above its own precision, which was built as asked;
- a decimal precision above the 38 the spec allows, which only a type factory more permissive than the spec can reach.

The raised bound also changes converted output types:

- `SELECT CAST(a AS VARCHAR(100000))` converts to `varchar<100000>`, where it converted to `varchar<65536>`;
- `a || b` over two `varchar<40000>` columns converts to `varchar<80000>`, where it converted to `string`;
- the least restrictive type of `BINARY(100000)` and `BINARY(5)` is `VARBINARY(100000)`, where it was `VARBINARY(65536)`.
* **isthmus:** a Calcite `CHAR(n)` literal converts to a
`fixedchar<n>` whose text is padded to the declared width, where it
previously carried the unpadded text and so a `fixedchar` of the text's
own length. A character value longer than the width it is declared as is
rejected rather than converted.
* **isthmus:** a NamedWrite or a NamedDdl carrying an emit mapping,
and a VirtualTableScan carrying a projection, no longer convert to
Calcite. They used to convert with the mapping or the projection
dropped, which produced a plan that did not describe the relation it
came from.
* **core:** `WindowBound.Preceding`/`Following.offset()` now
returns `Expression` instead of `long`.
`ExpressionProtoConverter.BoundConverter`'s public
`convert(WindowBound)` is now an instance method (reachable via
`ExpressionProtoConverter.toProto(WindowBound)`) instead of a static
utility. A plan with `bounds_type` unset (`BOUNDS_TYPE_UNSPECIFIED`)
alongside a bound that isn't Unbounded no longer parses; it must set
`bounds_type` to `ROWS` or `RANGE`, or use `Unbounded` on both sides.

### Features

* **core:** derive return types parameterized by a length or precision ([#1141](https://github.com/substrait-io/substrait-java/issues/1141)) ([0b206ab](https://github.com/substrait-io/substrait-java/commit/0b206ab499446e13ff3cb8ca20a637500e470c4a))
* **core:** support offset_expr on window bounds (spec v0.102.0) ([#1156](https://github.com/substrait-io/substrait-java/issues/1156)) ([dd5c37d](https://github.com/substrait-io/substrait-java/commit/dd5c37d1c87f79f63ba7348d9e3006e3c82a6adb)), closes [#1143](https://github.com/substrait-io/substrait-java/issues/1143)
* **isthmus:** convert REVERSE and INITCAP from Calcite ([#1251](https://github.com/substrait-io/substrait-java/issues/1251)) ([fffa05f](https://github.com/substrait-io/substrait-java/commit/fffa05f16ee2da7804b0b964259017ed3f761623))
* **isthmus:** let the builder transform the call converter list ([#1166](https://github.com/substrait-io/substrait-java/issues/1166)) ([436739d](https://github.com/substrait-io/substrait-java/commit/436739d65445840900afe9cd07ea9c734825628b))

### Bug Fixes

* **core:** visit a window relation's input when rewriting it ([#1248](https://github.com/substrait-io/substrait-java/issues/1248)) ([7643788](https://github.com/substrait-io/substrait-java/commit/7643788725abe9ea3e0fb592713f644a89b0b8ac))
* **examples:** print a day-time interval under its own label ([#1250](https://github.com/substrait-io/substrait-java/issues/1250)) ([3557ec1](https://github.com/substrait-io/substrait-java/commit/3557ec1a9ad4e7cf2aaae9f4f25076535ab420bd))
* **isthmus:** apply the emit mapping a virtual table carries ([#1189](https://github.com/substrait-io/substrait-java/issues/1189)) ([934a60e](https://github.com/substrait-io/substrait-java/commit/934a60ef252bc5531fa011c7d2b0d323eb427c56))
* **isthmus:** build a character literal from the type its conversion produced ([#1171](https://github.com/substrait-io/substrait-java/issues/1171)) ([85c03c7](https://github.com/substrait-io/substrait-java/commit/85c03c761e0107d233fd71e9670350f1e37d6926))
* **isthmus:** convert extended expressions with the provider's converter ([#1168](https://github.com/substrait-io/substrait-java/issues/1168)) ([7310fc8](https://github.com/substrait-io/substrait-java/commit/7310fc8ce620c141cb82ec60a3ef1c0ee9044f27))
* **isthmus:** keep the declared column order of an aggregate over grouping sets ([#1161](https://github.com/substrait-io/substrait-java/issues/1161)) ([81120b9](https://github.com/substrait-io/substrait-java/commit/81120b915bf748771a46366543dac85242ba3004))
* **isthmus:** keep the declared length of a wide character or binary type ([#1169](https://github.com/substrait-io/substrait-java/issues/1169)) ([0946799](https://github.com/substrait-io/substrait-java/commit/09467998e837f5c43cab1829208ff3cfe86eb4a0))
* **isthmus:** report an unsupported type whatever its fields are called ([#1249](https://github.com/substrait-io/substrait-java/issues/1249)) ([2f6c3db](https://github.com/substrait-io/substrait-java/commit/2f6c3dbe4f17e9cc6de8c2474f5f9a5a3de15bf4))
* **isthmus:** round-trip a virtual table whose rows are not all literals ([#1151](https://github.com/substrait-io/substrait-java/issues/1151)) ([fccc66e](https://github.com/substrait-io/substrait-java/commit/fccc66ebc8192362867d8cfc3e480a0484c85257))
* **spark:** report interval_year overflow instead of wrapping ([#1140](https://github.com/substrait-io/substrait-java/issues/1140)) ([481e44f](https://github.com/substrait-io/substrait-java/commit/481e44f7bd8d56ceb136b66390f43f4e0cd00782))

## [0.102.0](https://github.com/substrait-io/substrait-java/compare/v0.101.0...v0.102.0) (2026-08-30)

### ⚠ BREAKING CHANGES

* **isthmus:** a Calcite `TIME` or `TIMESTAMP` literal now converts to
a Substrait literal carrying its own precision rather than always
precision 6, so a plan built from `TIMESTAMP '2024-01-01 00:00:00'`
declares `precision_timestamp<0>` with a value in seconds where it
previously declared `precision_timestamp<6>` with a value in
microseconds. A `TIMESTAMP WITH LOCAL TIME ZONE` literal converts to
`precision_timestamp_tz` instead of `precision_timestamp`.

### Features

* **isthmus:** apply hint.output_names when converting a plan to Calcite ([#1158](https://github.com/substrait-io/substrait-java/issues/1158)) ([fdc78c0](https://github.com/substrait-io/substrait-java/commit/fdc78c0a0ea7fbbc4f3055cce40779277b567ea6))

### Bug Fixes

* **isthmus:** convert a virtual table with a struct column ([#1153](https://github.com/substrait-io/substrait-java/issues/1153)) ([e07d093](https://github.com/substrait-io/substrait-java/commit/e07d093ad93ffe478e27aa16c6cd312902eede8e))
* **isthmus:** convert pre-epoch temporal literals instead of throwing ([#1127](https://github.com/substrait-io/substrait-java/issues/1127)) ([fcfc36c](https://github.com/substrait-io/substrait-java/commit/fcfc36c333a3a8253ecb9188a01a7f1b6827efb7))
* **isthmus:** convert temporal literals at their declared type ([#1121](https://github.com/substrait-io/substrait-java/issues/1121)) ([d331f47](https://github.com/substrait-io/substrait-java/commit/d331f47af99abbb53d4a4f52fd878ebdf3b1167d))
* **isthmus:** keep the schema a CTAS or a created view declares ([#1181](https://github.com/substrait-io/substrait-java/issues/1181)) ([40bd9da](https://github.com/substrait-io/substrait-java/commit/40bd9daaad46a8120c94359545aaad8f930f9485))
* **isthmus:** refuse a created object's schema that names two columns the same ([#1188](https://github.com/substrait-io/substrait-java/issues/1188)) ([5ce7fb9](https://github.com/substrait-io/substrait-java/commit/5ce7fb94adcc8397b2744499a5ff56c17b6e1112))

## [0.101.0](https://github.com/substrait-io/substrait-java/compare/v0.100.0...v0.101.0) (2026-08-23)

### ⚠ BREAKING CHANGES

* **isthmus:** Substrait→Calcite conversion now represents a nullable
literal as a cast of the literal to its nullable type where it
previously produced a bare literal with a non-nullable type, and
converted row types become nullable accordingly. Calcite→Substrait
conversion folds nullability-only casts over literals into nullable
literals instead of Expression.Cast.
* **isthmus:** an `interval_day` precision outside 0 to 9 is now
rejected instead of silently narrowed to 6. The bound is
`getMaxScale(INTERVAL_DAY_SECOND)`, the same one Calcite validates an
interval qualifier against, so nothing that parses from SQL is refused.
Converted Calcite types and generated SQL now carry the interval's
declared precision, so `INTERVAL ... DAY TO SECOND(P)` replaces the
previous fixed `DAY TO SECOND(3)`. A Calcite interval literal whose
declared scale is below 3 now converts to a Substrait `interval_day` at
that scale, dropping the millisecond remainder towards zero, where it
previously reported `interval_day<6>` and kept it.
* **isthmus:** Converted Substrait datetime subtraction expressions
now use an Isthmus-owned operator without a Calcite Enumerable
implementation. Consumers executing these plans through the Enumerable
convention must provide an implementation or handle this operator before
execution.
* **core:** `DefaultExtensionCatalog.EXTENSION_TYPES` is removed
and `extension:io.substrait:extension_types` is no longer loaded into
`DEFAULT_COLLECTION`, so code referencing the constant no longer
compiles and plans referencing that URN — including previously
serialized ones — no longer import. To keep reading existing plans,
declare the point and line types in your own YAML under the original
URN.

### Features

* **core:** add HasExtension.withExtension for type-agnostic copies ([#1135](https://github.com/substrait-io/substrait-java/issues/1135)) ([14dc253](https://github.com/substrait-io/substrait-java/commit/14dc25390e8ee010cc97b1c1ce69c20addc86fea))
* **core:** handle RelCommon data for every relation type ([#1069](https://github.com/substrait-io/substrait-java/issues/1069)) ([6b5ba4e](https://github.com/substrait-io/substrait-java/commit/6b5ba4e5a4d88536145c12c360563e8cea583e7c))
* **core:** update to Substrait v0.101.0 ([#1103](https://github.com/substrait-io/substrait-java/issues/1103)) ([317a3ec](https://github.com/substrait-io/substrait-java/commit/317a3ec600ad724e994d9b059e63c8ed8c56821e))

### Bug Fixes

* **core:** derive MergeJoin's record type from both inputs ([#1112](https://github.com/substrait-io/substrait-java/issues/1112)) ([e4c5a9e](https://github.com/substrait-io/substrait-java/commit/e4c5a9e943e8afdd0f8255375c2f75cd7370d9bd))
* **core:** derive precision_time from PrecisionTimeLiteral ([#1136](https://github.com/substrait-io/substrait-java/issues/1136)) ([102bece](https://github.com/substrait-io/substrait-java/commit/102bece59948480896281ef3b85523eed9ed3059))
* **core:** report the missing path when an extension resource is absent ([#1115](https://github.com/substrait-io/substrait-java/issues/1115)) ([45181fb](https://github.com/substrait-io/substrait-java/commit/45181fb4845777fb473033a02d2969e27749568e))
* **core:** write rel-level advanced extensions on exchange rels ([#1101](https://github.com/substrait-io/substrait-java/issues/1101)) ([c08f84d](https://github.com/substrait-io/substrait-java/commit/c08f84da848689e5a20c207964a6cab5f35bad23))
* **isthmus:** preserve interval_day precision in both conversion directions ([#1120](https://github.com/substrait-io/substrait-java/issues/1120)) ([741d4bf](https://github.com/substrait-io/substrait-java/commit/741d4bff9153625bb1a39f481e03b204e310a789))
* **isthmus:** preserve literal nullability converting to Calcite ([#1110](https://github.com/substrait-io/substrait-java/issues/1110)) ([3b46130](https://github.com/substrait-io/substrait-java/commit/3b46130462302f8a1f526b5baad3c5e6879a2a2e))
* **isthmus:** use a distinct datetime subtraction operator ([#1099](https://github.com/substrait-io/substrait-java/issues/1099)) ([d14f0fd](https://github.com/substrait-io/substrait-java/commit/d14f0fdf7ec59d08562f1b822f28669485ed8cea))
* **spark:** accept Substrait precisions coarser than microseconds ([#1128](https://github.com/substrait-io/substrait-java/issues/1128)) ([961f83e](https://github.com/substrait-io/substrait-java/commit/961f83e5337d53b119b294c8042ca98267569d8a))

## [0.100.0](https://github.com/substrait-io/substrait-java/compare/v0.99.0...v0.100.0) (2026-08-16)

### ⚠ BREAKING CHANGES

* **core:** `ExpressionVisitor` gains
`visit(Expression.NestedMap)`. Direct implementors must add it;
implementors extending `AbstractExpressionVisitor` inherit the
`visitFallback` default and need no change. `NestedList.getType()` now
reports a nullable element type when any value is nullable, rather than
the type of the first value. Importing an `Expression.Nested` with no
arm set now throws `IllegalArgumentException` rather than
`UnsupportedOperationException`.
* validation that previously used `assert` now throws
unconditionally. Callers catching `AssertionError` must catch
`IllegalArgumentException` or `IllegalStateException` instead, and code
running without `-ea` — i.e. most deployments — will now see these
checks fire: `VirtualTableScan` and `Expression.NestedList` reject
malformed input both from their builders and from `ProtoRelConverter` /
`ProtoExpressionConverter`, and `VariadicParameterConsistencyValidator`
throws `IllegalArgumentException` rather than `AssertionError`.
* **isthmus:** removed LiteralConverter#convert(RexLiteral, boolean)
* **isthmus-cli:** `isthmus` with no arguments reports the missing SQL on
stderr and exits 2, where it used to print the usage on stdout and exit
0; `--help` still does the latter. Passing a query together with `-e` /
`--expression` is now rejected instead of silently ignoring the query.
* **isthmus:** An aggregate converted from Substrait to Calcite now
carries the plan's declared output type instead of Calcite's inferred
one, and may carry a binding-transport operator instead of the plain
SqlAggFunction.
- Output types follow the plan by default
  (OutputTypeSource.PLAN_OUTPUT); pass an AggregateConversion with
  OutputTypeSource.CALCITE_INFERENCE to
  ConverterProvider.builder().aggregateConversion(...) to restore the
  previous type behavior.
- Operator identity checks on a converted AggregateCall
  (call.getAggregation() == SUM) no longer hold for wrapped calls: read
  the invocation through AggregateFunctions.boundBinding, and call
  AggregateFunctions.unwrapBound(Aggregate) before executing a
  converted plan to replace bound calls with their delegates.
- Rollup, splitting, singleton flattening and static flattening are
  disabled for wrapped calls, each of which would re-infer the
  transformed call's type or discard the call, losing the carried type
  or binding.
- An aggregate with no groupings converts back to Substrait as a single
  empty grouping rather than none.
- ParameterizedType.StringLiteral.isWildcard() now follows the type
  grammar exactly (any, any0-any9), so a declaration whose parameter
  name merely starts with "any" no longer matches every argument type
  nor shares the signature key of any. No shipped extension is
  affected.
* **isthmus:** the public
`io.substrait.isthmus.expression.WindowRelFunctionConverter` is removed.
No shipped `ConverterProvider` ever instantiated it, so no configured
conversion path reached it, but it was public API with public
constructors and a public `convert(...)`, so a downstream that
constructed it directly will no longer compile. There is no drop-in
replacement: `WindowFunctionConverter` performs the same signature
matching against `SimpleExtension.WindowFunctionVariant`, but yields an
`Expression.WindowFunctionInvocation` rather than a
`ConsistentPartitionWindow.WindowRelFunctionInvocation`.

### Features

* **core:** support nested map expressions and import nested structs ([#1062](https://github.com/substrait-io/substrait-java/issues/1062)) ([64a08b7](https://github.com/substrait-io/substrait-java/commit/64a08b7db79810e3ec601a45e92979072bf45168))
* **core:** update to substrait v0.100.0 ([#1082](https://github.com/substrait-io/substrait-java/issues/1082)) ([e65e9d4](https://github.com/substrait-io/substrait-java/commit/e65e9d4c99c265551d0b745fdabd1280d40dffc3))
* **isthmus-cli:** explain common SQL conversion errors instead of dumping stack traces ([#1060](https://github.com/substrait-io/substrait-java/issues/1060)) ([4a97f9b](https://github.com/substrait-io/substrait-java/commit/4a97f9bbe3c728f3493275430654317c484d5f61))
* **isthmus:** convert nested struct and map expressions to and from Calcite ([#1063](https://github.com/substrait-io/substrait-java/issues/1063)) ([054be1b](https://github.com/substrait-io/substrait-java/commit/054be1bf29919ce55afd22964e40096e8e6ffd06))
* **isthmus:** observe field reference types ([#1080](https://github.com/substrait-io/substrait-java/issues/1080)) ([45d64e1](https://github.com/substrait-io/substrait-java/commit/45d64e1f3e03ee7641acee82a8cd2643e0623762))
* **isthmus:** preserve aggregate output types and semantics through Calcite ([#1017](https://github.com/substrait-io/substrait-java/issues/1017)) ([ac000bc](https://github.com/substrait-io/substrait-java/commit/ac000bc78fa67e97600df20c8ce65c874f372b2e))

### Bug Fixes

* **core:** make ProtoRelConverter.newTopN keep relAnchor on the way back from proto ([#1088](https://github.com/substrait-io/substrait-java/issues/1088)) ([186ef55](https://github.com/substrait-io/substrait-java/commit/186ef55b463480fae15c46ab2f924b202aa15c82))
* **isthmus:** preserve field types in sort and aggregate references ([#1090](https://github.com/substrait-io/substrait-java/issues/1090)) ([43da396](https://github.com/substrait-io/substrait-java/commit/43da396686843c8774a37163c79a206dcfcd25b8))
* **isthmus:** use schema types for virtual table literals ([#1065](https://github.com/substrait-io/substrait-java/issues/1065)) ([94900fe](https://github.com/substrait-io/substrait-java/commit/94900fe1da11de522584165538acd088ad9e26a2))
* replace assert-based validation with real exceptions ([#1058](https://github.com/substrait-io/substrait-java/issues/1058)) ([c6e0f08](https://github.com/substrait-io/substrait-java/commit/c6e0f086b61b18be4c85504b0250c81661294d6a))
* **spark:** omit dialect entries for types with no Spark sample value ([#1086](https://github.com/substrait-io/substrait-java/issues/1086)) ([4736310](https://github.com/substrait-io/substrait-java/commit/473631024fc33e7e65bfc984d94b83414c8e44cc))

### Code Refactoring

* **isthmus:** remove dead WindowRelFunctionConverter and de-duplicate call converters ([#1014](https://github.com/substrait-io/substrait-java/issues/1014)) ([5af64e9](https://github.com/substrait-io/substrait-java/commit/5af64e998b8f1c3b042075678614a760d044d819))

## [0.99.0](https://github.com/substrait-io/substrait-java/compare/v0.98.0...v0.99.0) (2026-08-09)

### ⚠ BREAKING CHANGES

* **core:** adds `Type.Unbound` and a new
`TypeVisitor.visit(Type.Unbound)` method that direct `TypeVisitor`
implementors must handle.

### Features

* **core:** bump substrait to v0.99.0 ([#1042](https://github.com/substrait-io/substrait-java/issues/1042)) ([af0d989](https://github.com/substrait-io/substrait-java/commit/af0d989777bd65d23031d3a826645c1f9bb7a273))
* **isthmus:** configurable unquoted identifier casing via the ConverterProvider builder ([#1037](https://github.com/substrait-io/substrait-java/issues/1037)) ([0af28cc](https://github.com/substrait-io/substrait-java/commit/0af28cc0332648c852fff9ab1e1026cbba00807c)), closes [#983](https://github.com/substrait-io/substrait-java/issues/983) [#983](https://github.com/substrait-io/substrait-java/issues/983) [#1035](https://github.com/substrait-io/substrait-java/issues/1035) [#1036](https://github.com/substrait-io/substrait-java/issues/1036)
* **isthmus:** observe scalar function types ([#1015](https://github.com/substrait-io/substrait-java/issues/1015)) ([243be42](https://github.com/substrait-io/substrait-java/commit/243be42d193e305f6a6839735bbc337488c5aa0a))
* **isthmus:** observe window function return types ([#1059](https://github.com/substrait-io/substrait-java/issues/1059)) ([353fe7b](https://github.com/substrait-io/substrait-java/commit/353fe7b90beebb2f58961a7b678650bffa4eb018))

### Bug Fixes

* **isthmus:** route native-image metadata queries through reflective provider ([#1046](https://github.com/substrait-io/substrait-java/issues/1046)) ([a6d4cb5](https://github.com/substrait-io/substrait-java/commit/a6d4cb508f4b1cb4b81ff9afff7338464b6ba953))

## [0.98.0](https://github.com/substrait-io/substrait-java/compare/v0.97.0...v0.98.0) (2026-08-02)

### ⚠ BREAKING CHANGES

* **isthmus:** the isthmus fat jar (`isthmus-<version>-all.jar` — the
`all` classifier / `shadowRuntimeElements` variant) is no longer
published to Maven Central. Consumers that referenced it explicitly
should depend on the regular `isthmus` artifact and its transitive
dependencies instead.

🤖 Generated with AI
* the substrait git submodule is gone. Checkouts no longer need
`--recurse-submodules`; the spec inputs come entirely from the substrait-packaging
artifacts pinned in the version catalog.

### Features

* **isthmus:** introduce a ConverterProvider builder ([#1036](https://github.com/substrait-io/substrait-java/issues/1036)) ([8643e2f](https://github.com/substrait-io/substrait-java/commit/8643e2f5515e9327ee12f1fe62a248f539fca118)), closes [#1035](https://github.com/substrait-io/substrait-java/issues/1035) [#983](https://github.com/substrait-io/substrait-java/issues/983) [#1035](https://github.com/substrait-io/substrait-java/issues/1035) [#1037](https://github.com/substrait-io/substrait-java/issues/1037)

### Build System

* **isthmus:** stop publishing the isthmus fat jar ([#1044](https://github.com/substrait-io/substrait-java/issues/1044)) ([1eb3c54](https://github.com/substrait-io/substrait-java/commit/1eb3c545e3ab1d54629a4ed9675424a506e014d3))
* source spec inputs from substrait-packaging artifacts, drop the submodule ([#1043](https://github.com/substrait-io/substrait-java/issues/1043)) ([8bc8034](https://github.com/substrait-io/substrait-java/commit/8bc8034e59a388dd1b362c3610b9ec2c77fdc0c8))

## [0.97.0](https://github.com/substrait-io/substrait-java/compare/v0.96.0...v0.97.0) (2026-07-26)

### ⚠ BREAKING CHANGES

* **isthmus:** The `SqlParser.Config`-based SQL parsing entry points (public
since v0.94.0) have been removed in favour of passing a `ConverterProvider`:

- `SubstraitSqlStatementParser.parseStatements(String, SqlParser.Config)`
- `SubstraitSqlToCalcite.convertQueries(String, Prepare.CatalogReader, SqlParser.Config)`
  and its 5-arg `convertQueries(..., SqlValidator, RelOptCluster, SqlParser.Config)` overload

To customise parser behaviour, subclass `ConverterProvider`, override
`getSqlParserConfig()`, and pass it to the `ConverterProvider`-based parsing methods.
* **core:** `Fetch.getOffset()`/`getCount()` now return
`Optional<Expression>` instead of `long`/`OptionalLong`. The generated
protobuf API also drops `FetchRel.offset`/`count`,
`HashJoinRel`/`MergeJoinRel.left_keys`/`right_keys`,
`ReadRel.VirtualTable.values`, and
`Expression.Literal.IntervalDayToSecond.microseconds`. Reading an
`IntervalDay` type with an unset precision now throws instead of
defaulting to 6.
* **core:** ** type expressions in extension YAMLs are now parsed
with conventional operator precedence, changing the parse of expressions
that relied on the previous uniform left-to-right precedence. The
generated protobuf API also drops `Type.user_defined_type_reference`.

## Verification
`./gradlew :core:check :isthmus:check :core:javadoc`, both Spark Scala
variants (`spark-3.5_2.12`, `spark-4.0_2.13`), and
`examples:substrait-spark` all pass.
* **core:** ** the generated protobuf API drops `Expression.Enum`
and the deprecated `args` accessors on the scalar, window, and aggregate
function messages. Use `FunctionArgument` (the `arguments` field)
instead.

## Verification
`./gradlew :core:check :isthmus:check :core:javadoc`, both Spark Scala
variants (`spark-3.5_2.12`, `spark-4.0_2.13`), and
`examples:substrait-spark` all pass.
* Isthmus now emits id-based outer references
(rel_anchor / rel_reference) instead of offset-based steps_out. It still
consumes both forms, but downstream consumers that only handle steps_out
must be updated to read rel_reference. Rel also gains an abstract
getRelAnchor() that non-Immutables Rel implementations must implement.
* **core:** remove deprecated Join.JoinType.SEMI/ANTI (#1006)
* **isthmus:** Converting a Substrait plan that uses
`MINUS_MULTISET` or `INTERSECTION_PRIMARY` to Calcite now throws
`UnsupportedOperationException` instead of producing an incorrect
Calcite relation. The supported set-difference operations are
`MINUS_PRIMARY` (`Minus all=false`) and `MINUS_PRIMARY_ALL` (`Minus
all=true`); the supported intersection operations are
`INTERSECTION_MULTISET` (`Intersect all=false`) and
`INTERSECTION_MULTISET_ALL` (`Intersect all=true`).

### Features

* **core:** add TopNRel physical operator ([#1007](https://github.com/substrait-io/substrait-java/issues/1007)) ([daef55b](https://github.com/substrait-io/substrait-java/commit/daef55b878287045e938d8105675cf3f92c23d82))
* **core:** bump substrait to v0.91.0 ([#1026](https://github.com/substrait-io/substrait-java/issues/1026)) ([482b898](https://github.com/substrait-io/substrait-java/commit/482b89852d24c4253da153837ae959bf0cd77281)), closes [#870](https://github.com/substrait-io/substrait-java/issues/870) [#871](https://github.com/substrait-io/substrait-java/issues/871)
* **core:** bump substrait to v0.93.0 ([#1027](https://github.com/substrait-io/substrait-java/issues/1027)) ([97db19b](https://github.com/substrait-io/substrait-java/commit/97db19b4a13ecd5a0bd0c5aad878650b9d6170b9)), closes [#872](https://github.com/substrait-io/substrait-java/issues/872) [#873](https://github.com/substrait-io/substrait-java/issues/873) [#868](https://github.com/substrait-io/substrait-java/issues/868)
* **core:** bump substrait to v0.95.0 ([#1028](https://github.com/substrait-io/substrait-java/issues/1028)) ([1792014](https://github.com/substrait-io/substrait-java/commit/1792014dbdcd56b96763cf0bc3f478fea0570c4e)), closes [#1107](https://github.com/substrait-io/substrait-java/issues/1107) [#863](https://github.com/substrait-io/substrait-java/issues/863) [#965](https://github.com/substrait-io/substrait-java/issues/965)
* **core:** bump substrait to v0.97.0 ([#1032](https://github.com/substrait-io/substrait-java/issues/1032)) ([598350b](https://github.com/substrait-io/substrait-java/commit/598350bcf4b99c1316194bcbd07932e63393bf99))
* **core:** bump substrait to v0.98.0 ([#1033](https://github.com/substrait-io/substrait-java/issues/1033)) ([a968058](https://github.com/substrait-io/substrait-java/commit/a9680585f21883c4479af006a5ba16f6555a1749))
* id-based outer-reference resolution (Substrait 0.89.0) ([#982](https://github.com/substrait-io/substrait-java/issues/982)) ([2375c2e](https://github.com/substrait-io/substrait-java/commit/2375c2e8b99adf1ef322094b3e654c4e93a4c17d)), closes [#869](https://github.com/substrait-io/substrait-java/issues/869)
* **isthmus:** inject ConverterProvider into the SQL statement parsers ([#1035](https://github.com/substrait-io/substrait-java/issues/1035)) ([e018342](https://github.com/substrait-io/substrait-java/commit/e0183423b619072ae2a6c3aecef45d9b796b082a))
* **isthmus:** map RIGHTSHIFT to Substrait shift_right ([#986](https://github.com/substrait-io/substrait-java/issues/986)) ([6a44814](https://github.com/substrait-io/substrait-java/commit/6a448148894fa59776ea4c84acca7d0aeb7cf750))
* **isthmus:** map Substrait concat to Calcite CONCAT_FUNCTION ([#1025](https://github.com/substrait-io/substrait-java/issues/1025)) ([a054f4f](https://github.com/substrait-io/substrait-java/commit/a054f4ff360ab5d691355a38ed965900ca34ad60))
* **isthmus:** remove invalid SetOp to Calcite relation mappings ([#998](https://github.com/substrait-io/substrait-java/issues/998)) ([5281a1c](https://github.com/substrait-io/substrait-java/commit/5281a1c288a31d4ed31b89e8183f29c400164e75))

### Bug Fixes

* **core:** type outer references against the enclosing scope on proto import ([#1034](https://github.com/substrait-io/substrait-java/issues/1034)) ([1dd1bf6](https://github.com/substrait-io/substrait-java/commit/1dd1bf6786c1a66b1657f1d88dee42142ca9c443))
* **isthmus:** elide redundant identity projections ([#1009](https://github.com/substrait-io/substrait-java/issues/1009)) ([aa51ae9](https://github.com/substrait-io/substrait-java/commit/aa51ae9a35d3eae31fd9979d6a4956f6d3c87092))

### Code Refactoring

* **core:** remove deprecated Join.JoinType.SEMI/ANTI ([#1006](https://github.com/substrait-io/substrait-java/issues/1006)) ([f625365](https://github.com/substrait-io/substrait-java/commit/f625365c669383a57ea80a2886376c20b2cf7cc3))

## [0.96.0](https://github.com/substrait-io/substrait-java/compare/v0.95.1...v0.96.0) (2026-07-19)

### Features

* **core:** support max length, scale, precision in Substrait dialect ([#977](https://github.com/substrait-io/substrait-java/issues/977)) ([f094981](https://github.com/substrait-io/substrait-java/commit/f0949815be582deea7ea34d3e1abf35f34cc258a)), closes [#950](https://github.com/substrait-io/substrait-java/issues/950) [#808](https://github.com/substrait-io/substrait-java/issues/808)

### Bug Fixes

* **ci:** pin semantic-release tooling and restore v0.95.0 and v0.95.1 notes ([#989](https://github.com/substrait-io/substrait-java/issues/989)) ([cff0d50](https://github.com/substrait-io/substrait-java/commit/cff0d50a57d9fb6e05051f56bb31bd689264245f))
* **isthmus:** std_dev, variance function mappings ([#780](https://github.com/substrait-io/substrait-java/issues/780)) ([17d3c30](https://github.com/substrait-io/substrait-java/commit/17d3c3039e7e1ffa3d59da9211e794c744f82872)), closes [substrait-io/substrait#1011](https://github.com/substrait-io/substrait/issues/1011) [substrait-io/substrait#1019](https://github.com/substrait-io/substrait/issues/1019) [#803](https://github.com/substrait-io/substrait-java/issues/803) [#807](https://github.com/substrait-io/substrait-java/issues/807) [substrait-io/substrait#1012](https://github.com/substrait-io/substrait/issues/1012)
* **isthmus:** support variadic concat conversion ([#1001](https://github.com/substrait-io/substrait-java/issues/1001)) ([91bb733](https://github.com/substrait-io/substrait-java/commit/91bb73385cf49f0878b90461a2d161208c30b3f9))

## [0.95.1](https://github.com/substrait-io/substrait-java/compare/v0.95.0...v0.95.1) (2026-07-12)

### Bug Fixes

* declare constants as final ([#996](https://github.com/substrait-io/substrait-java/issues/996)) ([a107b72](https://github.com/substrait-io/substrait-java/commit/a107b72347ef32cbcf246a9aba1473dc0824b5d2))

## [0.95.0](https://github.com/substrait-io/substrait-java/compare/v0.94.0...v0.95.0) (2026-07-05)

### ⚠ BREAKING CHANGES

* **core:** remove deprecated Time, Timestamp, TimestampTZ types and literals (#950)
* **deps:** Protobuf bindings are now generated using the v4
protobuf libraries, released in March 2024. Ensure that dependent
projects also use the v4 protobuf-java libraries, and be aware of the
breaking changes within the protobuf-java APIs documented at
https://protobuf.dev/news/v26/#java-breaking-changes

### Features

* **core:** add Substrait dialect support ([#861](https://github.com/substrait-io/substrait-java/issues/861)) ([ff76c77](https://github.com/substrait-io/substrait-java/commit/ff76c771d37f644ee57c77c7db0eb061804126f5))
* **core:** remove deprecated Time, Timestamp, TimestampTZ types and literals ([#950](https://github.com/substrait-io/substrait-java/issues/950)) ([71b940f](https://github.com/substrait-io/substrait-java/commit/71b940f94fcd711603d1cfbafb9a2002ea5fd0f5))
* **isthmus:** map execution context variables to/from Calcite ([#976](https://github.com/substrait-io/substrait-java/issues/976)) ([08c2889](https://github.com/substrait-io/substrait-java/commit/08c2889e675bb51ef6b5d39b8c9ed1e3811a474b))

### Bug Fixes

* **core:** add compiled output to javadocImmutable classpath ([#953](https://github.com/substrait-io/substrait-java/issues/953)) ([1d3ea51](https://github.com/substrait-io/substrait-java/commit/1d3ea51537ee6b3e944ae6db96d014ef15e37c41))
* **core:** validate Plan.Root output name count ([#812](https://github.com/substrait-io/substrait-java/issues/812)) ([4bd6b69](https://github.com/substrait-io/substrait-java/commit/4bd6b69ce535098da82d1ae33d6e2cfd78c62e78))
* **isthmus:** avoid NPE from dangling correlations left by partial decorrelation ([fbf2930](https://github.com/substrait-io/substrait-java/commit/fbf2930ce575a47a643940f3f5bcd89474dab3cc))
* **isthmus:** handle LITERAL_AGG in aggregate conversion ([52a32ba](https://github.com/substrait-io/substrait-java/commit/52a32bad575da67031ddd4e44caddeef641b9ed5))
* **isthmus:** use reachability-metadata.json for native image build ([#979](https://github.com/substrait-io/substrait-java/issues/979)) ([a1e48c6](https://github.com/substrait-io/substrait-java/commit/a1e48c6b4d38b5ec8750b1918263c35bc1a83dc0))
* **isthmus:** use Substrait type system when building Calcite RelBuilder ([#973](https://github.com/substrait-io/substrait-java/issues/973)) ([b370df5](https://github.com/substrait-io/substrait-java/commit/b370df50b8f35e802be3e78d3e5f87303b2e7517)), closes [#954](https://github.com/substrait-io/substrait-java/issues/954) [#955](https://github.com/substrait-io/substrait-java/issues/955)

### Build System

* **deps:** update protobuf from v3 to v4 ([#962](https://github.com/substrait-io/substrait-java/issues/962)) ([1516209](https://github.com/substrait-io/substrait-java/commit/1516209dd1c6801082a4a04649b5da79af4e0a1b))

## [0.94.0](https://github.com/substrait-io/substrait-java/compare/v0.93.0...v0.94.0) (2026-06-21)

### Features

* **core:** support ExecutionContextVariable ([#867](https://github.com/substrait-io/substrait-java/issues/867)) ([a649e0d](https://github.com/substrait-io/substrait-java/commit/a649e0da9951b62d1462a0f86601076af6e0f6e9))
* support new ComparisonJoinKey field in HashJoin/MergeJoin ([#845](https://github.com/substrait-io/substrait-java/issues/845)) ([9c2c750](https://github.com/substrait-io/substrait-java/commit/9c2c7507be1734243e1b43520256676769b499ec))

## [0.93.0](https://github.com/substrait-io/substrait-java/compare/v0.92.0...v0.93.0) (2026-06-14)

### ⚠ BREAKING CHANGES

* **core:** protobuf Aggregate.Grouping.grouping_expressions field is no longer supported
* **extensions:** changes the visibility of the `ScalarFunctionVariant.resolve()` function from public to package-private

### Features

* **core:** remove AggregateRel.Grouping.grouping_expressions ([#857](https://github.com/substrait-io/substrait-java/issues/857)) ([b38ca00](https://github.com/substrait-io/substrait-java/commit/b38ca005a132f1d100a4368ac4ee7e839bf10524))
* extend substrait builder api ([#773](https://github.com/substrait-io/substrait-java/issues/773)) ([594a168](https://github.com/substrait-io/substrait-java/commit/594a1683bfea0f4175e3a10df8d40c8379ca4aa1))
* **extensions:** support deprecation info in extensions ([#846](https://github.com/substrait-io/substrait-java/issues/846)) ([f7768d9](https://github.com/substrait-io/substrait-java/commit/f7768d914c89f6f2bbb4ffc7dd0da9e112bad6be))
* **extensions:** support impl-level description in extensions ([#848](https://github.com/substrait-io/substrait-java/issues/848)) ([eb453f2](https://github.com/substrait-io/substrait-java/commit/eb453f2ccbe1752de971f682738e718eaec8ff75))
* **pojo:** support plan execution behavior ([#791](https://github.com/substrait-io/substrait-java/issues/791)) ([50acd03](https://github.com/substrait-io/substrait-java/commit/50acd03fbda11b52cae24558b407dceea89a363a))

## [0.92.0](https://github.com/substrait-io/substrait-java/compare/v0.91.0...v0.92.0) (2026-06-07)

### Features

* **examples:** demonstrate Calcite optimization ([#776](https://github.com/substrait-io/substrait-java/issues/776)) ([a6a3b79](https://github.com/substrait-io/substrait-java/commit/a6a3b79ecae2431e2c781bfaef28b7bd35f3df11))

## [0.91.0](https://github.com/substrait-io/substrait-java/compare/v0.90.0...v0.91.0) (2026-05-24)

### Features

* **spark:** support multivariate AND/OR ([#837](https://github.com/substrait-io/substrait-java/issues/837)) ([19ca6aa](https://github.com/substrait-io/substrait-java/commit/19ca6aa64e470c932f24fc10d519aa9eadcb760d))

## [0.90.0](https://github.com/substrait-io/substrait-java/compare/v0.89.2...v0.90.0) (2026-05-17)

### Features

* **core,isthmus:** add DynamicParameter expression support ([#752](https://github.com/substrait-io/substrait-java/issues/752)) ([1770fa4](https://github.com/substrait-io/substrait-java/commit/1770fa4c49990732564dfff76ef35eec1664ddee))

## [0.89.2](https://github.com/substrait-io/substrait-java/compare/v0.89.1...v0.89.2) (2026-05-03)

### Bug Fixes

* **core:** correct type short names for binary and fixedbinary ([#826](https://github.com/substrait-io/substrait-java/issues/826)) ([48dcd3f](https://github.com/substrait-io/substrait-java/commit/48dcd3feeeb7012f82a7f78263fee3e6931e5e8f))

## [0.89.1](https://github.com/substrait-io/substrait-java/compare/v0.89.0...v0.89.1) (2026-04-26)

### Bug Fixes

* **spark:** correct handling of ‘remap’ property ([#818](https://github.com/substrait-io/substrait-java/issues/818)) ([2b7e89f](https://github.com/substrait-io/substrait-java/commit/2b7e89f976edd4288219042de3f5cf92b6b881c6))

## [0.89.0](https://github.com/substrait-io/substrait-java/compare/v0.88.0...v0.89.0) (2026-04-19)

### ⚠ BREAKING CHANGES

* **core:** bump to substrait v0.87.0 (#797)

### Features

* **core:** bump to substrait v0.87.0 ([#797](https://github.com/substrait-io/substrait-java/issues/797)) ([98009e1](https://github.com/substrait-io/substrait-java/commit/98009e10400b174cdfa64b089ec7177d330493b2))

### Bug Fixes

* **core:** correct mark join output schema ([#814](https://github.com/substrait-io/substrait-java/issues/814)) ([e7abfad](https://github.com/substrait-io/substrait-java/commit/e7abfad935791f73bad11ef3cff0326ba0e7a4d9))

## [0.88.0](https://github.com/substrait-io/substrait-java/compare/v0.87.0...v0.88.0) (2026-04-12)

### Features

* add missing extension YAMLs and test for completeness ([#723](https://github.com/substrait-io/substrait-java/issues/723)) ([c14f3e3](https://github.com/substrait-io/substrait-java/commit/c14f3e31b0c482e361131fe5417034030d15f478))
* **core:** add MaskExpression POJO and ReadRel projection support ([#782](https://github.com/substrait-io/substrait-java/issues/782)) ([6f79ac8](https://github.com/substrait-io/substrait-java/commit/6f79ac861c120596f6d65dbe3b864226af23ed8e))
* **core:** add typeVariationReference to UserDefined type ([#794](https://github.com/substrait-io/substrait-java/issues/794)) ([a7ad40a](https://github.com/substrait-io/substrait-java/commit/a7ad40ad1dcb1dcd5f5260f952a65e52d9199e62))

## [0.87.0](https://github.com/substrait-io/substrait-java/compare/v0.86.1...v0.87.0) (2026-03-29)

### Features

* **isthmus:** configurable fallback to dynamic function mapping ([#647](https://github.com/substrait-io/substrait-java/issues/647)) ([2370661](https://github.com/substrait-io/substrait-java/commit/237066110230c1be7fb76d0698dcf6f8b0e01604))

### Bug Fixes

* **isthmus:** assertFullRoundTrip for any_value ([#783](https://github.com/substrait-io/substrait-java/issues/783)) ([73c3ac3](https://github.com/substrait-io/substrait-java/commit/73c3ac3b72a5891161c492e62081d7837199942b))

## [0.86.1](https://github.com/substrait-io/substrait-java/compare/v0.86.0...v0.86.1) (2026-03-22)

### Bug Fixes

* **javadoc:** partial isthmus ([#759](https://github.com/substrait-io/substrait-java/issues/759)) ([8ffa3b3](https://github.com/substrait-io/substrait-java/commit/8ffa3b32ab6d5359575a531c3e0911958eb43713))

## [0.86.0](https://github.com/substrait-io/substrait-java/compare/v0.85.0...v0.86.0) (2026-03-19)

### Features

* add example on Dynamic fns ([#746](https://github.com/substrait-io/substrait-java/issues/746)) ([e710747](https://github.com/substrait-io/substrait-java/commit/e710747717a204af5ef4d278fe75afb38bffc584))
* add lambda expression support ([#710](https://github.com/substrait-io/substrait-java/issues/710)) ([190c071](https://github.com/substrait-io/substrait-java/commit/190c071e98092cf9682941f6f09b465cae623463))

### Bug Fixes

* **core:** use new aggregate grouping behavior in RelProtoConverter ([#744](https://github.com/substrait-io/substrait-java/issues/744)) ([dc33518](https://github.com/substrait-io/substrait-java/commit/dc3351820f8a6a426e091f7b12611b357d972f77))
* **examples:** update sql example ([#747](https://github.com/substrait-io/substrait-java/issues/747)) ([a4bb095](https://github.com/substrait-io/substrait-java/commit/a4bb095917b4e4ca38fea87e7f9ee9e566a64126))
* improve the javadoc generation ([#642](https://github.com/substrait-io/substrait-java/issues/642)) ([b06c786](https://github.com/substrait-io/substrait-java/commit/b06c7860057968b34a295301ca4d5be9e438e2ce))
* javadoc for isthmus-cli and examples ([#644](https://github.com/substrait-io/substrait-java/issues/644)) ([7cbeec5](https://github.com/substrait-io/substrait-java/commit/7cbeec5fae50f1beac463bd52bcf797246efbbab))
* **javadoc:** partial isthmus ([#758](https://github.com/substrait-io/substrait-java/issues/758)) ([5ee2b63](https://github.com/substrait-io/substrait-java/commit/5ee2b63e766402a123f717ecb1ff26ff6152fcde))
* **javadoc:** partial isthmus ([#765](https://github.com/substrait-io/substrait-java/issues/765)) ([57ac3fb](https://github.com/substrait-io/substrait-java/commit/57ac3fbd2d4dc85ab0b988fb3e0ad33a52884d86))
* **javadoc:** partial isthmus ([#766](https://github.com/substrait-io/substrait-java/issues/766)) ([9718899](https://github.com/substrait-io/substrait-java/commit/971889994207e2e847c8ddb00e74a8781b18fec8))
* **javadoc:** partial isthmus calcite ([#755](https://github.com/substrait-io/substrait-java/issues/755)) ([163e23a](https://github.com/substrait-io/substrait-java/commit/163e23ab460707914103f3ead01912f2b2d1e862))
* **javadoc:** partial isthmus calcite rel ([#756](https://github.com/substrait-io/substrait-java/issues/756)) ([68c8671](https://github.com/substrait-io/substrait-java/commit/68c8671960d213a3dba24084eb80fcf0746fb6e4))
* **javadoc:** partial isthmus sql ([#754](https://github.com/substrait-io/substrait-java/issues/754)) ([3fc1c58](https://github.com/substrait-io/substrait-java/commit/3fc1c58641ac701e65949b8f2a3ac2e0c5e66268))

## [0.85.0](https://github.com/substrait-io/substrait-java/compare/v0.84.1...v0.85.0) (2026-03-14)

### ⚠ BREAKING CHANGES

* **core:** fully drops URI usage

### Features

* **core:** bump substrait to v0.85.0, drop URI support ([#740](https://github.com/substrait-io/substrait-java/issues/740)) ([441d355](https://github.com/substrait-io/substrait-java/commit/441d355b184e6bd8000143111b64bb39583b7dec))

## [0.84.1](https://github.com/substrait-io/substrait-java/compare/v0.84.0...v0.84.1) (2026-03-14)

### Bug Fixes

* **isthmus:** fix calcite optimization when DDL statements are used ([#739](https://github.com/substrait-io/substrait-java/issues/739)) ([94a0188](https://github.com/substrait-io/substrait-java/commit/94a0188c10b9698931d2b4383eb59fa7a1bc514f))
* minimise overflow on timestamp conversion ([#737](https://github.com/substrait-io/substrait-java/issues/737)) ([dd89ce0](https://github.com/substrait-io/substrait-java/commit/dd89ce0a2d17069726fd62195a43e7a3f0577396))

## [0.84.0](https://github.com/substrait-io/substrait-java/compare/v0.83.0...v0.84.0) (2026-03-12)

### Features

* **core:** expose metadata from YAML extension files ([#691](https://github.com/substrait-io/substrait-java/issues/691)) ([b865296](https://github.com/substrait-io/substrait-java/commit/b865296f8088bb7abbbbce3730fa346445d5d6e5))
* **isthmus:** enable precision timestamp addition/subtraction ([#745](https://github.com/substrait-io/substrait-java/issues/745)) ([df13eb8](https://github.com/substrait-io/substrait-java/commit/df13eb8306afcb1ea748b6ce2c4f15265e5fffd5))

### Bug Fixes

* **core:** create precision time protobuf ([#742](https://github.com/substrait-io/substrait-java/issues/742)) ([824fc58](https://github.com/substrait-io/substrait-java/commit/824fc5868112945b7d1d3147e366cab74b302869))
* **isthmus:** support DDL statements in SqlToSubstrait conversion ([#736](https://github.com/substrait-io/substrait-java/issues/736)) ([ff3607d](https://github.com/substrait-io/substrait-java/commit/ff3607df30df17a038b74b5de3801a916a2af0b0))

## [0.83.0](https://github.com/substrait-io/substrait-java/compare/v0.82.0...v0.83.0) (2026-03-09)

### Features

* **isthmus:** migrate to PrecisionTime / PrecisionTimestamp ([#721](https://github.com/substrait-io/substrait-java/issues/721)) ([7b43752](https://github.com/substrait-io/substrait-java/commit/7b43752971b904e62cc8acaac9319e1594703022))
* **spark:** build and publish multi-variant targets ([#707](https://github.com/substrait-io/substrait-java/issues/707)) ([d3ce994](https://github.com/substrait-io/substrait-java/commit/d3ce9947cff8c53aebafbe0255e45df7dd371e95))

### Bug Fixes

* properly deprecate Time(stamp) in favor of PrecisionTime(stamp) ([#720](https://github.com/substrait-io/substrait-java/issues/720)) ([d4697f7](https://github.com/substrait-io/substrait-java/commit/d4697f7c0ee9b9e04b1561104e1036c25f16405b))
* release of spark variants failed ([#734](https://github.com/substrait-io/substrait-java/issues/734)) ([724aa22](https://github.com/substrait-io/substrait-java/commit/724aa22c855f875443997873aa2071231a634446))

## [0.82.0](https://github.com/substrait-io/substrait-java/compare/v0.81.0...v0.82.0) (2026-03-02)

### Features

* **core:** add SubstraitBuilder.fieldReference(s) methods for joins ([#712](https://github.com/substrait-io/substrait-java/issues/712)) ([66d7c0b](https://github.com/substrait-io/substrait-java/commit/66d7c0bff7638e3cff096e19762819c719d7a91b))
* introduce Type[#with](https://github.com/substrait-io/substrait-java/issues/with)Nullable(boolean) ([#713](https://github.com/substrait-io/substrait-java/issues/713)) ([ea1a708](https://github.com/substrait-io/substrait-java/commit/ea1a7084c7bae6bdca54431e244b9465054ba753))
* **spark:** support lpad and rpad functions ([#719](https://github.com/substrait-io/substrait-java/issues/719)) ([5cf6820](https://github.com/substrait-io/substrait-java/commit/5cf6820bf2a8d22454e6ae69a25d92c2122f8422))

### Bug Fixes

* **isthmus:** fix argument order for trim function mapping ([#714](https://github.com/substrait-io/substrait-java/issues/714)) ([45750bf](https://github.com/substrait-io/substrait-java/commit/45750bff27a8cd5dfdaa8bf8d6338f9149cf56f8))

## [0.81.0](https://github.com/substrait-io/substrait-java/compare/v0.80.0...v0.81.0) (2026-03-01)

### Features

* **isthmus:** support Substrait struct literal conversions ([#677](https://github.com/substrait-io/substrait-java/issues/677)) ([cd2535b](https://github.com/substrait-io/substrait-java/commit/cd2535b9cf34749baac5e60e2daa4a17690c19b6))

## [0.80.0](https://github.com/substrait-io/substrait-java/compare/v0.79.0...v0.80.0) (2026-02-24)

### ⚠ BREAKING CHANGES

* removed FeatureBoard class
* all constructors consuming a FeatureBoard have been
removed
* a number of methods/constructors have been replaced
with ConverterProvider equivalents

### Features

* introduce ConverterProvider to control conversion behaviour ([#649](https://github.com/substrait-io/substrait-java/issues/649)) ([bb58d42](https://github.com/substrait-io/substrait-java/commit/bb58d4233abb21d87b7d89f6778e3fa5043fcb9b))

## [0.79.0](https://github.com/substrait-io/substrait-java/compare/v0.78.0...v0.79.0) (2026-02-22)

### Features

* **isthmus:** add method to convert Plan into SQL strings using dialect ([#704](https://github.com/substrait-io/substrait-java/issues/704)) ([e75b621](https://github.com/substrait-io/substrait-java/commit/e75b621c8a73e032ba76964df70527b62ac7adff))
* **spark:** upgrade scala compiler to 2.13.18 ([#705](https://github.com/substrait-io/substrait-java/issues/705)) ([becd45e](https://github.com/substrait-io/substrait-java/commit/becd45e080085733222d4cb2b0b6d5f0438fa07c))

## [0.78.0](https://github.com/substrait-io/substrait-java/compare/v0.77.0...v0.78.0) (2026-02-01)

### Features

* **isthmus:** add strptime_* function mappings ([#695](https://github.com/substrait-io/substrait-java/issues/695)) ([d93efe4](https://github.com/substrait-io/substrait-java/commit/d93efe446de2e4a6e8f830ebfc20f9bb82a0f485))

## [0.77.0](https://github.com/substrait-io/substrait-java/compare/v0.76.0...v0.77.0) (2026-01-25)

### ⚠ BREAKING CHANGES

* io.substrait.relation.EmptyScan has been removed

### Features

* allow the creation of VirtualTableScans with no rows ([#682](https://github.com/substrait-io/substrait-java/issues/682)) ([32add4d](https://github.com/substrait-io/substrait-java/commit/32add4d9d621071887f84f9c3c2e50ee62eee803))

### Bug Fixes

* **core:** enforce NullLiteral nullable invariant ([#686](https://github.com/substrait-io/substrait-java/issues/686)) ([65c6881](https://github.com/substrait-io/substrait-java/commit/65c6881d60cc0db9e3632cb97659aea0d585ef3f)), closes [#685](https://github.com/substrait-io/substrait-java/issues/685)
* **isthmus:** preserve nullability in VirtualTableScan Calcite roundtrip ([#684](https://github.com/substrait-io/substrait-java/issues/684)) ([e1c5207](https://github.com/substrait-io/substrait-java/commit/e1c520764986d0762fa2091837c87dfe64fa9dfe)), closes [#683](https://github.com/substrait-io/substrait-java/issues/683)

## [0.76.0](https://github.com/substrait-io/substrait-java/compare/v0.75.0...v0.76.0) (2026-01-18)

### ⚠ BREAKING CHANGES

* **core:** `UserDefinedLiteral` immutable abstract class becomes a `UserDefinedAnyLiteral` and `UserDefinedStructLiteral`
* **core:** Removed `ExpressionCreator#userDefinedLiteral` method
* **core:** Removed all visitor methods operating on `Expression.UserDefinedLiteral`

### Features

* **core:** handle struct-based UDT literals ([#613](https://github.com/substrait-io/substrait-java/issues/613)) ([13309df](https://github.com/substrait-io/substrait-java/commit/13309df36b01b4fb3f4b8edc5c8ad8a8dffe2e92))

### Bug Fixes

* add javadoc to core (part i) ([#648](https://github.com/substrait-io/substrait-java/issues/648)) ([5e2d0bb](https://github.com/substrait-io/substrait-java/commit/5e2d0bb189fb24dbdc44d10c1c905fd0ef3f6e3a))
* **isthmus:** correct strpos parameter order ([#676](https://github.com/substrait-io/substrait-java/issues/676)) ([e0d0e52](https://github.com/substrait-io/substrait-java/commit/e0d0e52b56a0750a10f0612ba18818b99fd3c2d7))

## [0.75.0](https://github.com/substrait-io/substrait-java/compare/v0.74.0...v0.75.0) (2026-01-11)

### Features

* **isthmus:** improve DECIMAL type handling ([#655](https://github.com/substrait-io/substrait-java/issues/655)) ([#656](https://github.com/substrait-io/substrait-java/issues/656)) ([bce3e73](https://github.com/substrait-io/substrait-java/commit/bce3e7324738a070947b61e7cb8f949c5f6f45e6))

## [0.74.0](https://github.com/substrait-io/substrait-java/compare/v0.73.0...v0.74.0) (2025-12-21)

### Features

* handle parameterConsistency option in YAML extensions ([#624](https://github.com/substrait-io/substrait-java/issues/624)) ([acaecb5](https://github.com/substrait-io/substrait-java/commit/acaecb5c0ef8f18646bc9a6975599dc826bf74ee))
* **isthmus:** support month()-style datetime operators ([#643](https://github.com/substrait-io/substrait-java/issues/643)) ([82141bb](https://github.com/substrait-io/substrait-java/commit/82141bb01672dbb61a1f83cc7e8ae499125f5f7e))

### Bug Fixes

* add essential javadoc to remove warnings ([#639](https://github.com/substrait-io/substrait-java/issues/639)) ([89c8538](https://github.com/substrait-io/substrait-java/commit/89c853828eca43be531bc69f29081459bbbc291a))

## [0.73.0](https://github.com/substrait-io/substrait-java/compare/v0.72.0...v0.73.0) (2025-12-14)

### Features

* **isthmus:** add dynamic function conversion capabilities ([#457](https://github.com/substrait-io/substrait-java/issues/457)) ([c5b1536](https://github.com/substrait-io/substrait-java/commit/c5b1536cc346706afa3dd36e568455f2ef843e5d))
* support Nested Lists ([#627](https://github.com/substrait-io/substrait-java/issues/627)) ([717242a](https://github.com/substrait-io/substrait-java/commit/717242a53dc63221ac34d6b190a6786a0736d038))

## [0.72.0](https://github.com/substrait-io/substrait-java/compare/v0.71.0...v0.72.0) (2025-12-07)

### Features

* support Nested Structs ([#579](https://github.com/substrait-io/substrait-java/issues/579)) ([8845bbf](https://github.com/substrait-io/substrait-java/commit/8845bbff6954c2ba5105469401a94bf54c686f49))

## [0.71.0](https://github.com/substrait-io/substrait-java/compare/v0.70.0...v0.71.0) (2025-11-30)

### Features

* add ExchangeRel support to core ([#602](https://github.com/substrait-io/substrait-java/issues/602)) ([194f4e4](https://github.com/substrait-io/substrait-java/commit/194f4e4a31c0c81fdcd88431e6e008e72e3909b3))
* **isthmus:** mapping of string extract and pad fns ([#619](https://github.com/substrait-io/substrait-java/issues/619)) ([359cc7c](https://github.com/substrait-io/substrait-java/commit/359cc7ccadf92522c6b8cae8d0886e28c228586b))

### Bug Fixes

* add missing serialVersionUIDs ([#621](https://github.com/substrait-io/substrait-java/issues/621)) ([2e3ca32](https://github.com/substrait-io/substrait-java/commit/2e3ca32efc5e770d2ae4d584179353f07e75e0ef))

## [0.70.0](https://github.com/substrait-io/substrait-java/compare/v0.69.0...v0.70.0) (2025-11-23)

### Features

* **isthmus:** mapping of positional scalar fns ([#610](https://github.com/substrait-io/substrait-java/issues/610)) ([96541a9](https://github.com/substrait-io/substrait-java/commit/96541a9f2cc0cc0c38215b0a31473246732347c3))
* **isthmus:** support bitwise left shift ([#605](https://github.com/substrait-io/substrait-java/issues/605)) ([22448d1](https://github.com/substrait-io/substrait-java/commit/22448d1bd36c5face8675e31b85d5378d40901a0))

## [0.69.0](https://github.com/substrait-io/substrait-java/compare/v0.68.0...v0.69.0) (2025-11-16)

### Features

* enforce row type consistency with schema in virtual tables ([#601](https://github.com/substrait-io/substrait-java/issues/601)) ([a5322ea](https://github.com/substrait-io/substrait-java/commit/a5322eadfab67bfcdd34453fd94c9a559ccc762c))
* **isthmus:** log2, greatest and least scalar fn mappings added ([#598](https://github.com/substrait-io/substrait-java/issues/598)) ([848bfcf](https://github.com/substrait-io/substrait-java/commit/848bfcf83f4235574a686a4d48407a8f8ba5d99e))
* **isthmus:** true, false, distinct comparator scalar fn mappings ([#597](https://github.com/substrait-io/substrait-java/issues/597)) ([f59ecc5](https://github.com/substrait-io/substrait-java/commit/f59ecc5ad78eb8f8e79c664fbb4f81c572bb9aa1))

### Bug Fixes

* handle valid YAML extension types ([#595](https://github.com/substrait-io/substrait-java/issues/595)) ([ed25bed](https://github.com/substrait-io/substrait-java/commit/ed25bed9233b1bd393f128c580cf1ab7fbcca0b9)), closes [#594](https://github.com/substrait-io/substrait-java/issues/594)
* **isthmus:** support TPC-DS queries 1, 30, 81 ([#593](https://github.com/substrait-io/substrait-java/issues/593)) ([442f1f2](https://github.com/substrait-io/substrait-java/commit/442f1f2b171d8eb691f3dcc01c2d6fe03c6add8a))

## [0.68.0](https://github.com/substrait-io/substrait-java/compare/v0.67.0...v0.68.0) (2025-11-02)

### Features

* **isthmus:** mapping of angular scalar functions ([#586](https://github.com/substrait-io/substrait-java/issues/586)) ([9c4db92](https://github.com/substrait-io/substrait-java/commit/9c4db9207cec12a7cf1625ee29343ba402c864d6))
* **isthmus:** mapping of bitwise functions from substrait ([#582](https://github.com/substrait-io/substrait-java/issues/582)) ([e1e8689](https://github.com/substrait-io/substrait-java/commit/e1e86891369ee69be302a9c2eb3405395acee9f4))
* **isthmus:** mapping of factorial function from substrait ([#589](https://github.com/substrait-io/substrait-java/issues/589)) ([4b83666](https://github.com/substrait-io/substrait-java/commit/4b8366675108d506fd29f1cd355bd27712cafe73))
* **isthmus:** mapping of hyperbolic functions from substrait ([#581](https://github.com/substrait-io/substrait-java/issues/581)) ([ac9ad28](https://github.com/substrait-io/substrait-java/commit/ac9ad2839feb77288bee4d910133f89ef0324a16))
* **isthmus:** support fully qualified table names in SubstraitCreateStatementParser ([#575](https://github.com/substrait-io/substrait-java/issues/575)) ([ab5943e](https://github.com/substrait-io/substrait-java/commit/ab5943e53f73ed73f816f2c3f59502378b3bf15c))

## [0.67.0](https://github.com/substrait-io/substrait-java/compare/v0.66.0...v0.67.0) (2025-10-28)

### Features

* **core,isthmus:** support grouping set index in Aggregate ([#565](https://github.com/substrait-io/substrait-java/issues/565)) ([a00a811](https://github.com/substrait-io/substrait-java/commit/a00a811bb2043151b242169e92a65969b93bf5a4))
* **isthmus:** extend Schema collector for dml ([#570](https://github.com/substrait-io/substrait-java/issues/570)) ([3f0f8f1](https://github.com/substrait-io/substrait-java/commit/3f0f8f14cc8483250ced8a4a5293cf21e1ce85dd))
* **isthmus:** improve extensibility of SubstraitRelVisitor ([#553](https://github.com/substrait-io/substrait-java/issues/553)) ([3c3db23](https://github.com/substrait-io/substrait-java/commit/3c3db23b7c508cd50a6317a9970c1d0fe7b0ec16))
* **isthmus:** mapping of square root function from substrait to calcite ([#568](https://github.com/substrait-io/substrait-java/issues/568)) ([a140d21](https://github.com/substrait-io/substrait-java/commit/a140d21e88732f377effd61abd8e2a2958ce4d43))
* **spark:** dialect YAML file for spark converter ([#554](https://github.com/substrait-io/substrait-java/issues/554)) ([c4c6153](https://github.com/substrait-io/substrait-java/commit/c4c6153958182941a83b96beade193fd62652d81))

### Bug Fixes

* **core:** close AdvancedExtension serde gaps ([#569](https://github.com/substrait-io/substrait-java/issues/569)) ([2ba50cb](https://github.com/substrait-io/substrait-java/commit/2ba50cbf5f063817de6501e27346db6ea7a2b90c))
* **core:** disable @Generated annotations for immutables ([#560](https://github.com/substrait-io/substrait-java/issues/560)) ([7222906](https://github.com/substrait-io/substrait-java/commit/7222906351ecec1e8cf06085529fb4c53c1d25d0))
* prevents exception on construction of `FunctionConverter` with duplicate functions ([#564](https://github.com/substrait-io/substrait-java/issues/564)) ([1b1dc73](https://github.com/substrait-io/substrait-java/commit/1b1dc73f6bab54abfdb41f810b77eaa01ebb7b01)), closes [#562](https://github.com/substrait-io/substrait-java/issues/562)
* **spark:** add versions for jackson dependencies ([#576](https://github.com/substrait-io/substrait-java/issues/576)) ([3605322](https://github.com/substrait-io/substrait-java/commit/36053226839f3943faa7e4c5a704c3b35574a0bd))
* **spark:** convert UnsafeArrayData literal to substrait ([#557](https://github.com/substrait-io/substrait-java/issues/557)) ([a6b2187](https://github.com/substrait-io/substrait-java/commit/a6b21874b24431699d75d9b22d528d7b02e3fd9a))

## [0.66.0](https://github.com/substrait-io/substrait-java/compare/v0.65.0...v0.66.0) (2025-10-09)

### ⚠ BREAKING CHANGES

* **core:** Plan now uses POJO AdvancedExtension
* **core:** Optimization class is now nested under AdvancedExtension
* **core:** Enhancement class is now nested under AdvancedExtension
* **core:** EmptyOptimization has been removed
* uri() methods are now urn()
* namespace() methods are now urn()
* removed SimpleExtension.loadDefaults

### Features

* **core:** use AdvancedExtension POJO in Plan POJO ([#533](https://github.com/substrait-io/substrait-java/issues/533)) ([2819bc6](https://github.com/substrait-io/substrait-java/commit/2819bc681f5b4d14bb54f4de83d4e0065a4ea3db))
* enable handling of URNs alongside URIs ([#522](https://github.com/substrait-io/substrait-java/issues/522)) ([26e1e3e](https://github.com/substrait-io/substrait-java/commit/26e1e3e43b3ce63a4893707f13579ee42bb97025))
* handle new grouping mechanism in AggregateRel protos ([#521](https://github.com/substrait-io/substrait-java/issues/521)) ([637ffbf](https://github.com/substrait-io/substrait-java/commit/637ffbfbdf5cb230fd60932a6aa7e2d235c74445))
* introduce DefaultExtensionCatalog.DEFAULT_COLLECTION ([#529](https://github.com/substrait-io/substrait-java/issues/529)) ([a15d9c7](https://github.com/substrait-io/substrait-java/commit/a15d9c7608808da9ad54e40fca0f625b3db1adba))
* **isthmus:** support subquery nested in project ([#530](https://github.com/substrait-io/substrait-java/issues/530)) ([c7a1a34](https://github.com/substrait-io/substrait-java/commit/c7a1a34686c8227fe6f9b92cdf9430c73868e9b6))
* **spark:** support Hive DDL / Insert operations ([#518](https://github.com/substrait-io/substrait-java/issues/518)) ([c20836e](https://github.com/substrait-io/substrait-java/commit/c20836e1b5eef7dcc569b60466f33f49471d70ea))

### Bug Fixes

* **isthmus:** improve derivation of AggregateRel return type ([#508](https://github.com/substrait-io/substrait-java/issues/508)) ([cf4ad93](https://github.com/substrait-io/substrait-java/commit/cf4ad93df23f2df5b4252b28b663e76a27406989))
* **spark:** sporadic failures in Hive test suite ([#540](https://github.com/substrait-io/substrait-java/issues/540)) ([c6c552d](https://github.com/substrait-io/substrait-java/commit/c6c552dc84d43877a37954b393b6f475fce0b53c))

## [0.65.0](https://github.com/substrait-io/substrait-java/compare/v0.64.0...v0.65.0) (2025-09-22)

### Features

* **isthmus:** introduce SqlToSubstrait[#convert](https://github.com/substrait-io/substrait-java/issues/convert) method ([#473](https://github.com/substrait-io/substrait-java/issues/473)) ([418742f](https://github.com/substrait-io/substrait-java/commit/418742f81135d5ac6347289aae008e0a54720cef))
* **isthmus:** introduce SubstraitSqlToCalcite and SubstraitStatementParser ([#474](https://github.com/substrait-io/substrait-java/issues/474)) ([8906eb8](https://github.com/substrait-io/substrait-java/commit/8906eb87a826da3188757b296bebbf83a6266bf8))
* **isthmus:** support limited processing of DDL statements([#432](https://github.com/substrait-io/substrait-java/issues/432)) ([260a1c4](https://github.com/substrait-io/substrait-java/commit/260a1c42f7d1ffc771ee50b481972ca95ee3e4e4))

### Bug Fixes

* **isthmus:** tpcds q67 ([#503](https://github.com/substrait-io/substrait-java/issues/503)) ([77e7f8f](https://github.com/substrait-io/substrait-java/commit/77e7f8ff58286dedf11c30c0605b8c2ed2c49acf))

### Reverts

* remove incorrect override of Project output schema ([9c0248a](https://github.com/substrait-io/substrait-java/commit/9c0248afa987440c185c34eb99c6f35f8c073cfd))

## [0.64.0](https://github.com/substrait-io/substrait-java/compare/v0.63.0...v0.64.0) (2025-08-11)

### Features

* **core:** handle all Hint fields ([#469](https://github.com/substrait-io/substrait-java/issues/469)) ([3dfe665](https://github.com/substrait-io/substrait-java/commit/3dfe665b421a832071de99d2a1bd996b53641583))

### Bug Fixes

* **isthmus-cli:** use correct version in Isthmus CLI help ([#456](https://github.com/substrait-io/substrait-java/issues/456)) ([d61d8c4](https://github.com/substrait-io/substrait-java/commit/d61d8c44b252ab2653ac282fa4266717bc0a7e4d))

## [0.63.0](https://github.com/substrait-io/substrait-java/compare/v0.62.1...v0.63.0) (2025-08-03)

### Features

* **core,isthmus:** add DML support to SqlToSubstrait ([#431](https://github.com/substrait-io/substrait-java/issues/431)) ([76684d8](https://github.com/substrait-io/substrait-java/commit/76684d83f7bdc5295f6370c73ef2cb79acc927dd))
* **spark:** add LogicalRDD support ([#451](https://github.com/substrait-io/substrait-java/issues/451)) ([142c574](https://github.com/substrait-io/substrait-java/commit/142c5749989532cc5198075c87ac1fedd08d60ab))
* **spark:** support insert/append operations ([#429](https://github.com/substrait-io/substrait-java/issues/429)) ([1954fc8](https://github.com/substrait-io/substrait-java/commit/1954fc8df5fbd7366b0dcac7205ab69454a5843b))

### Bug Fixes

* **isthmus:** handle subqueries with outer field references ([#426](https://github.com/substrait-io/substrait-java/issues/426)) ([7cf1ccf](https://github.com/substrait-io/substrait-java/commit/7cf1ccff7abc249324f6bd52062d586087c94a3c))

## [0.62.1](https://github.com/substrait-io/substrait-java/compare/v0.62.0...v0.62.1) (2025-07-27)

### Bug Fixes

* **isthmus-cli:** fix tpch_smoke.sh test script ([#450](https://github.com/substrait-io/substrait-java/issues/450)) ([7906dae](https://github.com/substrait-io/substrait-java/commit/7906dae271faccccd11cd0d957c8ae9e7c4d0488))

## [0.62.0](https://github.com/substrait-io/substrait-java/compare/v0.61.0...v0.62.0) (2025-07-13)

### ⚠ BREAKING CHANGES

* ExpressionVisitor methods have new Context parameter
* RelVisitor methods have new Context parameter
* FunArgVisitor methods have new Context parameter
* **isthmus:** removed SqlToSubstrait#execute(String sql, List tables)
* **isthmus:** removed SqlToSubstrait#execute(String sql, String name, Schema schema)
* **isthmus:** removed SubstraitToSql#substraitRelToCalciteRel(Rel relRoot, List tables)
* **isthmus:** removed SubstraitToSql#toSql(RelNode root)

### Features

* add visit context to Rel, Expression and FuncArg Visitors ([#427](https://github.com/substrait-io/substrait-java/issues/427)) ([0e9c492](https://github.com/substrait-io/substrait-java/commit/0e9c4926a6e8341df07d541fd2a451d3c2117f81))
* **isthmus:** additional parsing and unparsing utils for SQL ([#430](https://github.com/substrait-io/substrait-java/issues/430)) ([f87929d](https://github.com/substrait-io/substrait-java/commit/f87929d00775e767b69de782e52859b9c2499b68))

## [0.61.0](https://github.com/substrait-io/substrait-java/compare/v0.60.0...v0.61.0) (2025-06-29)

### Features

* add additional builder methods  ([#425](https://github.com/substrait-io/substrait-java/issues/425)) ([bb4c3bd](https://github.com/substrait-io/substrait-java/commit/bb4c3bd2e260537488e7212cc370ae968dbabf5a))
* **core:** add UpdateRel ([#421](https://github.com/substrait-io/substrait-java/issues/421)) ([5e6741d](https://github.com/substrait-io/substrait-java/commit/5e6741d8059f632432eb5722026c562f881ff873))
* **isthmus:** support for SQL TRIM function ([#401](https://github.com/substrait-io/substrait-java/issues/401)) ([1f0e4de](https://github.com/substrait-io/substrait-java/commit/1f0e4ded677ced7cb50ec346b996c6abf2ac3280))
* **spark:** use core spec bitwise shift functions ([#424](https://github.com/substrait-io/substrait-java/issues/424)) ([8f14f62](https://github.com/substrait-io/substrait-java/commit/8f14f625a15178bb0440080d5ae136e5ca242a4f))

### Bug Fixes

* **core:** convert hints in ProtoRelConverter ([#420](https://github.com/substrait-io/substrait-java/issues/420)) ([e0a0fda](https://github.com/substrait-io/substrait-java/commit/e0a0fdaf49e9583bbd85af30889a43ea0051e0d5))

## [0.60.0](https://github.com/substrait-io/substrait-java/compare/v0.59.0...v0.60.0) (2025-06-18)

### Features

* **core:** add DdlRel ([#410](https://github.com/substrait-io/substrait-java/issues/410)) ([18a12d5](https://github.com/substrait-io/substrait-java/commit/18a12d5b8c14ee3101c34af2211104e462e9ffb2))

## [0.59.0](https://github.com/substrait-io/substrait-java/compare/v0.58.0...v0.59.0) (2025-06-15)

### Features

* expose Nullability and Decomposability enums ([#415](https://github.com/substrait-io/substrait-java/issues/415)) ([e445a50](https://github.com/substrait-io/substrait-java/commit/e445a504d807eaff687e06b7aac1d404ea7735a0))
* support Version field in plans ([#406](https://github.com/substrait-io/substrait-java/issues/406)) ([de8bf2a](https://github.com/substrait-io/substrait-java/commit/de8bf2abce302dadbcead2364f6f950fc5ad6673))

### Bug Fixes

* add fallback to version lookup ([#413](https://github.com/substrait-io/substrait-java/issues/413)) ([ac707e2](https://github.com/substrait-io/substrait-java/commit/ac707e2738df9465685b8214a9e53e01415971f3))
* **core:** create and use SubstraitVersion Java class ([#416](https://github.com/substrait-io/substrait-java/issues/416)) ([1cb2eec](https://github.com/substrait-io/substrait-java/commit/1cb2eec1e61ce645fb8bcfe3a8cce5e62ecebaf0))
* **isthmus,spark:** add MANIFEST.MF specification version to JAR ([#412](https://github.com/substrait-io/substrait-java/issues/412)) ([33c83dc](https://github.com/substrait-io/substrait-java/commit/33c83dc2babb4114607333d8299eced88e4afa01))

## [0.58.0](https://github.com/substrait-io/substrait-java/compare/v0.57.0...v0.58.0) (2025-06-08)

### Features

* add new join types ([#402](https://github.com/substrait-io/substrait-java/issues/402)) ([5907815](https://github.com/substrait-io/substrait-java/commit/59078154160a08e356276d16c5c50739325cc4ee))
* **core:** add WriteRel ([#404](https://github.com/substrait-io/substrait-java/issues/404)) ([e0cd29f](https://github.com/substrait-io/substrait-java/commit/e0cd29f8f0ece0781fa94f1473e32ce93ddc9944))
* **isthmus:** upgrade Apache Calcite to 1.40.0 ([#403](https://github.com/substrait-io/substrait-java/issues/403)) ([bbe77ef](https://github.com/substrait-io/substrait-java/commit/bbe77efdae98738a16ecdff6d40c990a1061de79))

### Bug Fixes

* **core:** start functionAnchors at 1 instead of 0 ([#408](https://github.com/substrait-io/substrait-java/issues/408)) ([007accf](https://github.com/substrait-io/substrait-java/commit/007accf75f71576cc91cd8d52e97fab771b5cfd1))

## [0.57.0](https://github.com/substrait-io/substrait-java/compare/v0.56.0...v0.57.0) (2025-05-25)

### Features

* **spark:** add support for trim functions ([#400](https://github.com/substrait-io/substrait-java/issues/400)) ([ea961a0](https://github.com/substrait-io/substrait-java/commit/ea961a0859bc93c777a89e2db38851de0058ce4f))

## [0.56.0](https://github.com/substrait-io/substrait-java/compare/v0.55.0...v0.56.0) (2025-05-04)

### ⚠ BREAKING CHANGES

* LookupCalciteSchema has been removed

### Features

* introduce SchemaCollector ([#391](https://github.com/substrait-io/substrait-java/issues/391)) ([5d3abd8](https://github.com/substrait-io/substrait-java/commit/5d3abd8ede1d694d9c9d50e5ad6c581cc7fcc97f))
* **isthmus:** upgrade to Calcite 1.39.0 ([#393](https://github.com/substrait-io/substrait-java/issues/393)) ([4d3640d](https://github.com/substrait-io/substrait-java/commit/4d3640d52291ea2dec2bfbf76f8f9f972ab98a7f))

## [0.55.0](https://github.com/substrait-io/substrait-java/compare/v0.54.1...v0.55.0) (2025-04-27)

### Features

* **isthmus:** enable CHAR upcasting in Calcite function calls ([#338](https://github.com/substrait-io/substrait-java/issues/338)) ([a1fbe53](https://github.com/substrait-io/substrait-java/commit/a1fbe53be4a3dd29ac20f061e9cb30fbe728c010))

## [0.54.1](https://github.com/substrait-io/substrait-java/compare/v0.54.0...v0.54.1) (2025-04-20)

### Bug Fixes

* broken link in readme.md ([#389](https://github.com/substrait-io/substrait-java/issues/389)) ([5d8e148](https://github.com/substrait-io/substrait-java/commit/5d8e148b180a26cb4a4f24b6425cac35db2ae41b))

## [0.54.0](https://github.com/substrait-io/substrait-java/compare/v0.53.0...v0.54.0) (2025-04-13)

### ⚠ BREAKING CHANGES

* **isthmus:** converting a Calcite RelRoot no longer produces a Substrait Rel

### Features

* **isthmus:** convert Calcite RelRoot to Substrait Plan.Root ([#370](https://github.com/substrait-io/substrait-java/issues/370)) ([b7abddd](https://github.com/substrait-io/substrait-java/commit/b7abddd4f05d9d45a37f163f398c611f39228f87))
* **isthmus:** support more datetime extract variants ([#360](https://github.com/substrait-io/substrait-java/issues/360)) ([134c224](https://github.com/substrait-io/substrait-java/commit/134c22400003d7eea71c701344a9e4c8dedb9ba8))
* **pojo:** add builder methods to Plan and Plan.Root ([#374](https://github.com/substrait-io/substrait-java/issues/374)) ([ae70dc4](https://github.com/substrait-io/substrait-java/commit/ae70dc4fe62813b30059e61015cf94231ba937b6))
* **spark:** add some date functions ([#373](https://github.com/substrait-io/substrait-java/issues/373)) ([2ece486](https://github.com/substrait-io/substrait-java/commit/2ece486585845f518af9f5317c4df3a543cfa9ed))
* **spark:** make SparkSession optional ([#385](https://github.com/substrait-io/substrait-java/issues/385)) ([b67599e](https://github.com/substrait-io/substrait-java/commit/b67599ebd558b84f3249c0cf7d7ec0a733cceb76))

### Bug Fixes

* **isthmus:** use explicit return type for scalar function expressions ([#355](https://github.com/substrait-io/substrait-java/issues/355)) ([867697c](https://github.com/substrait-io/substrait-java/commit/867697c030410a0334800e9c107733078f9c4805))
* **spark:** remove internal functions MakeDecimal and UnscaledValue ([#386](https://github.com/substrait-io/substrait-java/issues/386)) ([7a689e9](https://github.com/substrait-io/substrait-java/commit/7a689e906d7579bff6dd10797796855adaa2e989))
* **spark:** use ImmutableFileFormat builders ([#384](https://github.com/substrait-io/substrait-java/issues/384)) ([7b520a7](https://github.com/substrait-io/substrait-java/commit/7b520a77ad1798effadb014ce9791c8e4ebd76da))

## [0.53.0](https://github.com/substrait-io/substrait-java/compare/v0.52.0...v0.53.0) (2025-04-06)

### ⚠ BREAKING CHANGES

* **isthmus:** removed AllowsSqlBatch from FeatureBoard
* **isthmus:** removed SqlConformance from FeatureBoard
* **isthmus:** removed CrossJoinPolicy from FeatureBoard
* removed function-based table lookup conversion methods

### Features

* **isthmus:** always allow batch queries ([#372](https://github.com/substrait-io/substrait-java/issues/372)) ([2d17d58](https://github.com/substrait-io/substrait-java/commit/2d17d58d8ba4c2ae089f0c0acb1e6ab5d2de54e9))
* **isthmus:** always emit Cross relation when possible ([#367](https://github.com/substrait-io/substrait-java/issues/367)) ([7705243](https://github.com/substrait-io/substrait-java/commit/77052432237bc1d529a49f8b05b7577c854b93bc))
* **isthmus:** parse SQL using SqlConformanceEnum.LENIENT  ([#368](https://github.com/substrait-io/substrait-java/issues/368)) ([2ce3501](https://github.com/substrait-io/substrait-java/commit/2ce3501c516bdc8021d772983cbaba12ff88a2f1))
* new Prepare.CatalogReader based APIs for SQL to/from Substrait ([#363](https://github.com/substrait-io/substrait-java/issues/363)) ([3852640](https://github.com/substrait-io/substrait-java/commit/385264096cd6f33997e53bf64d6b1bcbcff1fec3))

### Bug Fixes

* missing throws for CREATE statement conversion failures ([#364](https://github.com/substrait-io/substrait-java/issues/364)) ([339b59c](https://github.com/substrait-io/substrait-java/commit/339b59ce9dd348bb6ddbc770f40582bc09b61958))
* **spark:** enable aliased expressions to round-trip ([#348](https://github.com/substrait-io/substrait-java/issues/348)) ([791f7ce](https://github.com/substrait-io/substrait-java/commit/791f7ceefbaa070678e980271693590bb680ef02))

## [0.52.0](https://github.com/substrait-io/substrait-java/compare/v0.51.0...v0.52.0) (2025-03-30)

### ⚠ BREAKING CHANGES

* **spark:** root names for plans now include nested names
* type derivation for Set now matches spec
* type derivation for Join now handles ANTI and SEMI
* validate and refine ScalarSubquery return type during proto conversion
* set nullability of aggregate references and groupings coming from Spark

### Features

* add `unquotedcasing` option to Isthmus CLI ([#351](https://github.com/substrait-io/substrait-java/issues/351)) ([f859c2e](https://github.com/substrait-io/substrait-java/commit/f859c2e9f64cd9ff8873b06aa4e45bde8b7071ae))
* **isthmus:** add support for scalar subqueries ([#353](https://github.com/substrait-io/substrait-java/issues/353)) ([5b12f9b](https://github.com/substrait-io/substrait-java/commit/5b12f9b42852424f68d90ffc8a24b506ac5ab2ae))
* **isthmus:** support exists and unique set predicates ([#354](https://github.com/substrait-io/substrait-java/issues/354)) ([424e8b3](https://github.com/substrait-io/substrait-java/commit/424e8b3ced43917ef3c43441eca8d081a3e80d0e))
* **spark:** support for Struct types and literals ([#342](https://github.com/substrait-io/substrait-java/issues/342)) ([f27004a](https://github.com/substrait-io/substrait-java/commit/f27004af97381f04faa2c921092534b88120f870))
* **spark:** support merged structures ([#346](https://github.com/substrait-io/substrait-java/issues/346)) ([9e4afb9](https://github.com/substrait-io/substrait-java/commit/9e4afb9dc0be63a77f73b3270ef02264f4cee15f))

### Bug Fixes

* added protobuf roundtrip testing to Spark and fixed surfaced issued ([#315](https://github.com/substrait-io/substrait-java/issues/315)) ([fd74922](https://github.com/substrait-io/substrait-java/commit/fd74922e0cf2b2c1643b9bc2920e836c8559f1e2))

## [0.51.0](https://github.com/substrait-io/substrait-java/compare/v0.50.0...v0.51.0) (2025-03-23)

### ⚠ BREAKING CHANGES

* parsed SQL no longer uses the default Calcite type system
* ToProto#toProto now consumes a RelProtoConverter

build: enable protobuf compilation for use with Isthmus tests
test: add RelExtensionRoundtripTest

Helps verify that substrait-java can handle Extension relations from
protobuf to Calcite and back

### Features

* allow for more ergonomic conversion of Extension relations ([#341](https://github.com/substrait-io/substrait-java/issues/341)) ([d705f5a](https://github.com/substrait-io/substrait-java/commit/d705f5afb56cef28221aed0904da55541e3c2a6e))
* **spark:** support round, floor and ceil functions ([#347](https://github.com/substrait-io/substrait-java/issues/347)) ([2d7fd37](https://github.com/substrait-io/substrait-java/commit/2d7fd37b39c3be4366d48e7eeadc30644645f2ed))
* **spark:** support SELECT without FROM clause ([#344](https://github.com/substrait-io/substrait-java/issues/344)) ([d91b44f](https://github.com/substrait-io/substrait-java/commit/d91b44fd7c7fbea7f75046f188eb63ada6d77a7a))

### Bug Fixes

* use SubstraitTypeSystem when parsing SQL ([#350](https://github.com/substrait-io/substrait-java/issues/350)) ([128d497](https://github.com/substrait-io/substrait-java/commit/128d497ed87ad7cd45cc96e5eeb5fa73870b7b65))

## [0.50.0](https://github.com/substrait-io/substrait-java/compare/v0.49.0...v0.50.0) (2025-03-16)

### Features

* **isthmus:** convert Substrait EmptyScan to Calcite Values relation ([#340](https://github.com/substrait-io/substrait-java/issues/340)) ([1ec0c57](https://github.com/substrait-io/substrait-java/commit/1ec0c577ea3f4dad32ac15301cf237173796d47b))
* **isthmus:** support converting Substrait Plan.Root to Calcite RelRoot ([#339](https://github.com/substrait-io/substrait-java/issues/339)) ([42b87ae](https://github.com/substrait-io/substrait-java/commit/42b87ae885e809404204a166d2addb5e4780150a))
* **spark:** support ExistenceJoin internal join type ([#333](https://github.com/substrait-io/substrait-java/issues/333)) ([59270f2](https://github.com/substrait-io/substrait-java/commit/59270f2abf92e2b2362f583238eddafb25e5ef91))

### Bug Fixes

* **isthmus:** sql day/time interval conversion ([#335](https://github.com/substrait-io/substrait-java/issues/335)) ([9900782](https://github.com/substrait-io/substrait-java/commit/990078222f8a45e55cb4d2f9a4d4253d20ee5621))

## [0.49.0](https://github.com/substrait-io/substrait-java/compare/v0.48.0...v0.49.0) (2025-03-09)

### Features

* **pojo:** support best_effort_filter on ReadRel messages ([780a0bb](https://github.com/substrait-io/substrait-java/commit/780a0bb22a6cc625cd118eeb59a5f013bc468ba0))

## [0.48.0](https://github.com/substrait-io/substrait-java/compare/v0.47.0...v0.48.0) (2025-02-24)

### Features

* **isthmus:** support full expressions in SortRel ([#322](https://github.com/substrait-io/substrait-java/issues/322)) ([80f8678](https://github.com/substrait-io/substrait-java/commit/80f867891450f8ecb24c9e363ff6d161fc0e5b0b))

## [0.47.0](https://github.com/substrait-io/substrait-java/compare/v0.46.1...v0.47.0) (2025-02-09)

### ⚠ BREAKING CHANGES

* **pojo:** AggregationPhase enum has a new allowed value

### Features

* **pojo:** add UNSPECIFIED value to AggregationPhase enum ([#320](https://github.com/substrait-io/substrait-java/issues/320)) ([a0ef1dd](https://github.com/substrait-io/substrait-java/commit/a0ef1dd2cd79df43dbecf4ec28f64fa8c7216993))
* **spark:** add support for DelimiterSeparatedTextReadOptions ([#323](https://github.com/substrait-io/substrait-java/issues/323)) ([13da183](https://github.com/substrait-io/substrait-java/commit/13da1839dfb75f09e5fe7b61b7301efca5bcbef6))

### Bug Fixes

* **isthmus:** more standard SQL for TPCDS query 72 ([#326](https://github.com/substrait-io/substrait-java/issues/326)) ([b4afdb2](https://github.com/substrait-io/substrait-java/commit/b4afdb25364eefa2094c7d86c2c19581a8054e1b))

## [0.46.1](https://github.com/substrait-io/substrait-java/compare/v0.46.0...v0.46.1) (2024-12-22)

### Bug Fixes

* **spark:** casting date/time requires timezone ([#318](https://github.com/substrait-io/substrait-java/issues/318)) ([af5a615](https://github.com/substrait-io/substrait-java/commit/af5a6153892b474ada1876a85fd2c203ba8fe90a))

## [0.46.0](https://github.com/substrait-io/substrait-java/compare/v0.45.1...v0.46.0) (2024-12-01)

### Features

* **spark:** add some numeric function mappings ([#317](https://github.com/substrait-io/substrait-java/issues/317)) ([6bb46ac](https://github.com/substrait-io/substrait-java/commit/6bb46ac46ba63fc38d15b8913fb3b3b09f9939b3))

## [0.45.1](https://github.com/substrait-io/substrait-java/compare/v0.45.0...v0.45.1) (2024-11-24)

### Bug Fixes

* **spark:** incorrect conversion of expand relation ([#316](https://github.com/substrait-io/substrait-java/issues/316)) ([6c78d48](https://github.com/substrait-io/substrait-java/commit/6c78d48126859e72a402b4bdab45c877db77ae18))

## [0.45.0](https://github.com/substrait-io/substrait-java/compare/v0.44.0...v0.45.0) (2024-10-27)

### ⚠ BREAKING CHANGES

* **spark:** Spark TimestampNTZType is now emitted as Substrait PrecisionTimestamp
* **spark:** Spark TimestampType is now emitted as Substrait PrecisionTimestampTZ

feat(core): added support for Expression.EmptyMapLiteral

### Features

* **spark:** add Window support ([#307](https://github.com/substrait-io/substrait-java/issues/307)) ([b3f61a2](https://github.com/substrait-io/substrait-java/commit/b3f61a20606b20e950e62180c9b140b31c82414d))
* **spark:** additional type and literal support ([#311](https://github.com/substrait-io/substrait-java/issues/311)) ([513a049](https://github.com/substrait-io/substrait-java/commit/513a04951e2fd3c2bf6767ad2eedb913df8d893e))
* **spark:** bitwise functions ([#309](https://github.com/substrait-io/substrait-java/issues/309)) ([b8ccd8b](https://github.com/substrait-io/substrait-java/commit/b8ccd8b0af4f95d6a27d8512607ee912d249df0a))
* **spark:** convert VirtualTableScan to LocalRelation ([#312](https://github.com/substrait-io/substrait-java/issues/312)) ([3f2cc1e](https://github.com/substrait-io/substrait-java/commit/3f2cc1e3bb136251c794999d3592690e00b31ddb))
* **spark:** enable upper/lower/concat/coalesce string functions ([#308](https://github.com/substrait-io/substrait-java/issues/308)) ([fc8a764](https://github.com/substrait-io/substrait-java/commit/fc8a764f2f18ef7ae33eed86102b3f7d1bbb1b90))

### Bug Fixes

* propagate sorts in aggregate function invocation proto->rel ([#313](https://github.com/substrait-io/substrait-java/issues/313)) ([75ebac2](https://github.com/substrait-io/substrait-java/commit/75ebac26290cc5ebee5cde4c59d3a829a2f5c05b))
* **spark:** nullability of output columns of expand relation ([#310](https://github.com/substrait-io/substrait-java/issues/310)) ([6413e55](https://github.com/substrait-io/substrait-java/commit/6413e55925f680d9a1b56b1213838ddd06c3a547))

## [0.44.0](https://github.com/substrait-io/substrait-java/compare/v0.43.0...v0.44.0) (2024-10-20)

### Features

* **spark:** map EqualNullSafe fn to is_not_distinct_from ([#306](https://github.com/substrait-io/substrait-java/issues/306)) ([357cc01](https://github.com/substrait-io/substrait-java/commit/357cc01a087cc7b6efe699d4921a688a11eeddb3))
* **spark:** support conversion of boolean types ([#305](https://github.com/substrait-io/substrait-java/issues/305)) ([d5452ad](https://github.com/substrait-io/substrait-java/commit/d5452add8815ab19d13a72a71305deefc06aff05))

## [0.43.0](https://github.com/substrait-io/substrait-java/compare/v0.42.0...v0.43.0) (2024-10-13)

### Features

* **spark:** support for FetchRel offset field ([#296](https://github.com/substrait-io/substrait-java/issues/296)) ([d22c07f](https://github.com/substrait-io/substrait-java/commit/d22c07f474bcc6d7894f455f8b4f723b313638a8))

## [0.42.0](https://github.com/substrait-io/substrait-java/compare/v0.41.0...v0.42.0) (2024-10-06)

### ⚠ BREAKING CHANGES

* EXCEPT ALL and INTERSECT ALL now output different SetOps

### Features

* **spark:** add MakeDecimal support ([#298](https://github.com/substrait-io/substrait-java/issues/298)) ([eec9727](https://github.com/substrait-io/substrait-java/commit/eec97274dc4b008335d59fc8d131de09ad818e67))
* **spark:** support UNION ALL in SparkSql ([#301](https://github.com/substrait-io/substrait-java/issues/301)) ([b55d8b0](https://github.com/substrait-io/substrait-java/commit/b55d8b04e007a112fff090b50db6b7c06c7bb63e))

### Miscellaneous Chores

* update to substrait v0.57.0 ([#300](https://github.com/substrait-io/substrait-java/issues/300)) ([eb484a3](https://github.com/substrait-io/substrait-java/commit/eb484a3037e50f6abfbb783aa36c4e9bb5449432))

## [0.41.0](https://github.com/substrait-io/substrait-java/compare/v0.40.0...v0.41.0) (2024-09-29)

### Features

* add ExpandRel support to core and Spark ([#295](https://github.com/substrait-io/substrait-java/issues/295)) ([32fea18](https://github.com/substrait-io/substrait-java/commit/32fea180e68ad7b0954e649a870e5e0ba8d7a6ed))

## [0.40.0](https://github.com/substrait-io/substrait-java/compare/v0.39.0...v0.40.0) (2024-09-22)

### ⚠ BREAKING CHANGES

* IntervalDay now has "subsecond" and "precision" fields instead
of "microseconds". Old protobufs should be still read correctly.

### Features

* support new IntervalCompound and updated IntervalDay types ([#288](https://github.com/substrait-io/substrait-java/issues/288)) ([e24ce6f](https://github.com/substrait-io/substrait-java/commit/e24ce6f3288f247c80f8162135ee4feddd705ff3))

## [0.39.0](https://github.com/substrait-io/substrait-java/compare/v0.38.1...v0.39.0) (2024-09-01)

### Features

* **isthmus:** injectable TypeConverter for window fn converters ([#291](https://github.com/substrait-io/substrait-java/issues/291)) ([d625648](https://github.com/substrait-io/substrait-java/commit/d6256487f75032e2e8fc803976d916e4a5bc44bd))

## [0.38.1](https://github.com/substrait-io/substrait-java/compare/v0.38.0...v0.38.1) (2024-08-18)

### Bug Fixes

* **core:** output nullability of IfThen depends on all possible outputs ([a0ca17b](https://github.com/substrait-io/substrait-java/commit/a0ca17bdb12aa7c3acbf9b5700fd546434bb2899))
* **core:** wrong type derivation for ConsistentPartitionWindow ([#286](https://github.com/substrait-io/substrait-java/issues/286)) ([60575b3](https://github.com/substrait-io/substrait-java/commit/60575b3ddc6f9abd7040ccc3d70be69bdf19403f))

## [0.38.0](https://github.com/substrait-io/substrait-java/compare/v0.37.0...v0.38.0) (2024-08-11)

### Features

* make ProtoRelConverter utility methods protected ([#285](https://github.com/substrait-io/substrait-java/issues/285)) ([3864710](https://github.com/substrait-io/substrait-java/commit/386471036d7cf93bd86a19b8511f20979aa7f23f))

## [0.37.0](https://github.com/substrait-io/substrait-java/compare/v0.36.0...v0.37.0) (2024-07-21)

### ⚠ BREAKING CHANGES

* AdvancedExtension#getOptimization() has been removed. Use getOptimizations() instead.

### Features

* literal support for precision timestamp types ([#283](https://github.com/substrait-io/substrait-java/issues/283)) ([94996f9](https://github.com/substrait-io/substrait-java/commit/94996f916478ed8141e5fb54b1c8411cc80f4abd))
* validate VirtualTableScan field names with schema ([#284](https://github.com/substrait-io/substrait-java/issues/284)) ([0f8514a](https://github.com/substrait-io/substrait-java/commit/0f8514a95f0ffa2c3cca645652ef91ebfd3ccb9d))

### Miscellaneous Chores

* update to substrait 0.52.0 ([#282](https://github.com/substrait-io/substrait-java/issues/282)) ([ada8d0b](https://github.com/substrait-io/substrait-java/commit/ada8d0be54b8bbd260b194c4e93f02ed42821b5d))

## [0.36.0](https://github.com/substrait-io/substrait-java/compare/v0.35.0...v0.36.0) (2024-07-14)

### ⚠ BREAKING CHANGES

* Expression#options now returns List<FunctionOption>
* ProtoAggregateFunctionConverter#from(AggregateFunction) now returns AggregateFunctionInvocation

### Bug Fixes

* include FunctionOptions when converting functions ([#278](https://github.com/substrait-io/substrait-java/issues/278)) ([e574913](https://github.com/substrait-io/substrait-java/commit/e57491333c7dd05ae3b1400e2185f807af1f5f88))

## [0.35.0](https://github.com/substrait-io/substrait-java/compare/v0.34.0...v0.35.0) (2024-06-30)

### Features

* deprecate Timestamp and TimestampTZ visit functions ([#273](https://github.com/substrait-io/substrait-java/issues/273)) ([8a8253e](https://github.com/substrait-io/substrait-java/commit/8a8253ec1f077b81d0da6503e299662048fca825))
* introduce substrait-spark module ([#271](https://github.com/substrait-io/substrait-java/issues/271)) ([8537dca](https://github.com/substrait-io/substrait-java/commit/8537dca93b410177f2ee5aefffe83f7c02a3668c))

## [0.34.0](https://github.com/substrait-io/substrait-java/compare/v0.33.0...v0.34.0) (2024-06-23)

### ⚠ BREAKING CHANGES

* getDfsNames() has been removed from VirtualTableScan
* getInitialSchema() not longer has a default implementation in VirtualTableScan

### Bug Fixes

* set VirtualTableScan schema explicitly ([#272](https://github.com/substrait-io/substrait-java/issues/272)) ([f1192cf](https://github.com/substrait-io/substrait-java/commit/f1192cfaf6c84fb1e466bae6eda75ba164444aa8))

## [0.33.0](https://github.com/substrait-io/substrait-java/compare/v0.32.0...v0.33.0) (2024-06-16)

### Features

* **isthmus:** support for PrecisionTimestamp conversions ([#262](https://github.com/substrait-io/substrait-java/issues/262)) ([e726904](https://github.com/substrait-io/substrait-java/commit/e72690425cb31e52bc37550c1c4851db1b927651))

### Bug Fixes

* **isthmus:** correct SLF4J dependency ([#268](https://github.com/substrait-io/substrait-java/issues/268)) ([3134504](https://github.com/substrait-io/substrait-java/commit/31345045d522bf85bc60a59d52e4dd55601abbf8))

## [0.32.0](https://github.com/substrait-io/substrait-java/compare/v0.31.0...v0.32.0) (2024-06-04)

### ⚠ BREAKING CHANGES

* Substrait FP32 is now mapped to Calcite REAL instead of FLOAT
* Calcite FLOAT is now mapped to Substrait FP64 instead of FP32

In Calcite, the Sql Type Names DOUBLE and FLOAT correspond to FP64, and REAL corresponds to FP32

### Bug Fixes

* account for struct fields in VirtualTableScan check ([#255](https://github.com/substrait-io/substrait-java/issues/255)) ([3bbcf82](https://github.com/substrait-io/substrait-java/commit/3bbcf82687bc51fdb1695436c198e91ba56befed))
* map Calcite REAL to Substrait FP32 ([#261](https://github.com/substrait-io/substrait-java/issues/261)) ([37331c2](https://github.com/substrait-io/substrait-java/commit/37331c2fbee679fd5ec482d8ff4d16f1c7c1c5c0))

## [0.31.0](https://github.com/substrait-io/substrait-java/compare/v0.30.0...v0.31.0) (2024-05-05)


### ⚠ BREAKING CHANGES

* **isthumus:** CLI related functionality is now in the io.substrait.isthmus.cli package

### Features

* allow deployment time selection of logging framework [#243](https://github.com/substrait-io/substrait-java/issues/243) ([#244](https://github.com/substrait-io/substrait-java/issues/244)) ([72bab63](https://github.com/substrait-io/substrait-java/commit/72bab63edf6c4ffb12c3c4b0e4f49d066e0c5524))
* **isthumus:** extract CLI into isthmus-cli project [#248](https://github.com/substrait-io/substrait-java/issues/248) ([#249](https://github.com/substrait-io/substrait-java/issues/249)) ([a49de62](https://github.com/substrait-io/substrait-java/commit/a49de62c670274cccfa8b94fb86e88b36fc716d3))

## [0.30.0](https://github.com/substrait-io/substrait-java/compare/v0.29.1...v0.30.0) (2024-04-28)


### ⚠ BREAKING CHANGES

* ParameterizedTypeVisitor has new visit methods
* TypeExpressionVisitor has new visit methods
* TypeVisitor has new visit methods
* BaseProtoTypes has new visit methods

### Bug Fixes

* handle FetchRels with only offset set ([#252](https://github.com/substrait-io/substrait-java/issues/252)) ([b334e1d](https://github.com/substrait-io/substrait-java/commit/b334e1d4004ebc4598cab7bc076f3d477e97a52a))


### Miscellaneous Chores

* update to substrait 0.48.0 ([#250](https://github.com/substrait-io/substrait-java/issues/250)) ([572fe57](https://github.com/substrait-io/substrait-java/commit/572fe57ccf473e3d680f8928dd5f6833583350cc))

## [0.29.1](https://github.com/substrait-io/substrait-java/compare/v0.29.0...v0.29.1) (2024-03-31)


### Bug Fixes

* correct function compound names for IntervalDay and IntervalYear [#240](https://github.com/substrait-io/substrait-java/issues/240) ([#242](https://github.com/substrait-io/substrait-java/issues/242)) ([856331b](https://github.com/substrait-io/substrait-java/commit/856331bae9901e618663622bbf60eaf923dea5b8))

## [0.29.0](https://github.com/substrait-io/substrait-java/compare/v0.28.1...v0.29.0) (2024-03-17)


### ⚠ BREAKING CHANGES

* **isthmus:** method ExpressionCreator.cast(Type, Expression) has been removed

### Features

* **isthmus:** support for safe casting ([#236](https://github.com/substrait-io/substrait-java/issues/236)) ([72785ad](https://github.com/substrait-io/substrait-java/commit/72785ad1a4bd1ba8481d75ddaf4f1a822bf9bf6b))

## [0.28.1](https://github.com/substrait-io/substrait-java/compare/v0.28.0...v0.28.1) (2024-03-10)


### Bug Fixes

* use coercive function matcher before least restrictive matcher ([#237](https://github.com/substrait-io/substrait-java/issues/237)) ([e7aa8ff](https://github.com/substrait-io/substrait-java/commit/e7aa8ff1fe11dd784074138bf75c1afa140b59db))

## [0.28.0](https://github.com/substrait-io/substrait-java/compare/v0.27.0...v0.28.0) (2024-02-25)


### Features

* **isthmus:** add WindowRelFunctionConverter ([#234](https://github.com/substrait-io/substrait-java/issues/234)) ([a5e1a21](https://github.com/substrait-io/substrait-java/commit/a5e1a219f273906fc068f1c3b91f6c59b87ca8ba))
* **isthmus:** improve signature matching for functions with wildcard arguments ([#226](https://github.com/substrait-io/substrait-java/issues/226)) ([ec1887c](https://github.com/substrait-io/substrait-java/commit/ec1887cf5778ff0f3cce50d03cfed43a46c9f2ba))


### Bug Fixes

* disable task caches in the gradle build ([#233](https://github.com/substrait-io/substrait-java/issues/233)) ([7879f2b](https://github.com/substrait-io/substrait-java/commit/7879f2b21832531f04a07cb9fcbb6e900f060c6c))
* **isthmus:** allow for conversion of plans containing Calcite SqlAggFunctions ([#230](https://github.com/substrait-io/substrait-java/issues/230)) ([0bdac49](https://github.com/substrait-io/substrait-java/commit/0bdac4949b26896e4c7da50b6362debacee365a1)), closes [#180](https://github.com/substrait-io/substrait-java/issues/180)

## [0.27.0](https://github.com/substrait-io/substrait-java/compare/v0.26.0...v0.27.0) (2024-02-18)


### ⚠ BREAKING CHANGES

* ExpressionVisitor now has a `visit(Expression.EmptyListLiteral)` method
* LiteralConstructorConverter constructor now requires a TypeConverter

### Features

* add support for empty list literals ([#227](https://github.com/substrait-io/substrait-java/issues/227)) ([2a98e3c](https://github.com/substrait-io/substrait-java/commit/2a98e3c97c3dad734bfe95a1846df36894513048))
* **pojo:** add POJO representation and converters for ConsistentPartitionWindowRel ([#231](https://github.com/substrait-io/substrait-java/issues/231)) ([f148bbb](https://github.com/substrait-io/substrait-java/commit/f148bbb8bb3f0feefa64d34f7644faf849f046e8))
* support for user-defined type literals ([#232](https://github.com/substrait-io/substrait-java/issues/232)) ([ca8187f](https://github.com/substrait-io/substrait-java/commit/ca8187ffd9be688b8aa9a3c45d8ab1b11e42a001))

## [0.26.0](https://github.com/substrait-io/substrait-java/compare/v0.25.0...v0.26.0) (2024-02-11)


### Features

* **isthmus:** support for replace ([#224](https://github.com/substrait-io/substrait-java/issues/224)) ([e96f4ba](https://github.com/substrait-io/substrait-java/commit/e96f4baa7e2aca179bda0eac1563297ef96a117c))
* **isthmus:** support for SQL expressions in CLI ([#209](https://github.com/substrait-io/substrait-java/issues/209)) ([e63388d](https://github.com/substrait-io/substrait-java/commit/e63388d1206edc894ab065b6ce13a8213d6cf066))


### Bug Fixes

* update bad URLs in the release readme ([#225](https://github.com/substrait-io/substrait-java/issues/225)) ([aad2739](https://github.com/substrait-io/substrait-java/commit/aad2739094620a63a8bf83d577c558d055bacaa3))

## [0.25.0](https://github.com/substrait-io/substrait-java/compare/v0.24.0...v0.25.0) (2024-01-21)


### ⚠ BREAKING CHANGES

* **isthmus:** signatures for aggregate building utils have changed

* feat: additional builder methods for arithmetic aggregate functions
* feat: sortField builder method
* feat: grouping builder method
* feat: add, subtract, multiply, divide and negate methods for builder
* refactor: extract row matching assertions to PlanTestBase
* feat(isthmus): improved Calcite support for Substrait Aggregate rels
* refactor: builder functions for aggregates and aggregate functions now
consume and return Aggregate.Measure instead of
AggregateFunctionInvocation

### Features

* enable conversion of SQL expressions to Substrait ExtendedExpressions ([#191](https://github.com/substrait-io/substrait-java/issues/191)) ([750220e](https://github.com/substrait-io/substrait-java/commit/750220e10b61d3bdff426e2ee4ee9a4ffcc71487))
* improved error messages for Substrait conversion failures ([#221](https://github.com/substrait-io/substrait-java/issues/221)) ([#222](https://github.com/substrait-io/substrait-java/issues/222)) ([8c70245](https://github.com/substrait-io/substrait-java/commit/8c70245d1f361005417a7184640d919eb6f36f77))
* **isthmus:** improved Calcite support for Substrait Aggregate rels  ([#214](https://github.com/substrait-io/substrait-java/issues/214)) ([1689c93](https://github.com/substrait-io/substrait-java/commit/1689c9348afc1116982c5e8a5c821f2590ca094e))

## [0.24.0](https://github.com/substrait-io/substrait-java/compare/v0.23.0...v0.24.0) (2024-01-07)


### Features

* introduce DefaultExtensionCatalog ([#217](https://github.com/substrait-io/substrait-java/issues/217)) ([35f9b62](https://github.com/substrait-io/substrait-java/commit/35f9b628ecc2c986c19dd5b8d50fc4a478d5a881))
* **isthmus:** additional output formats for cli ([#216](https://github.com/substrait-io/substrait-java/issues/216)) ([6e62f46](https://github.com/substrait-io/substrait-java/commit/6e62f46f69739ce31f0ed5cd3cdce11170d2cf57))

## [0.23.0](https://github.com/substrait-io/substrait-java/compare/v0.22.0...v0.23.0) (2023-12-18)


### Features

* **isthmus:** support for char_length ([#212](https://github.com/substrait-io/substrait-java/issues/212)) ([7424483](https://github.com/substrait-io/substrait-java/commit/7424483fc858f8fd2896d4a1cce0318ef83e50b0))
* **pojo:** support for extended expressions ([#206](https://github.com/substrait-io/substrait-java/issues/206)) ([9e023a7](https://github.com/substrait-io/substrait-java/commit/9e023a70a374541e949877dbe01609ea56dbfdae))

## [0.22.0](https://github.com/substrait-io/substrait-java/compare/v0.21.0...v0.22.0) (2023-11-26)


### Features

* **isthmus:** support inPredicate expression ([#205](https://github.com/substrait-io/substrait-java/issues/205)) ([133ab83](https://github.com/substrait-io/substrait-java/commit/133ab8335ccf57b50ddf7a12f7822c81613bc30a))

## [0.21.0](https://github.com/substrait-io/substrait-java/compare/v0.20.0...v0.21.0) (2023-11-19)


### Features

* add MergeJoinRel ([#201](https://github.com/substrait-io/substrait-java/issues/201)) ([237179f](https://github.com/substrait-io/substrait-java/commit/237179f9f170c30f34ed09a1810db19e3725a5bc))

## [0.20.0](https://github.com/substrait-io/substrait-java/compare/v0.19.0...v0.20.0) (2023-11-07)


### ⚠ BREAKING CHANGES

* RelCopyOnWriteVisitor now extends RelVisitor and has generic type parameter

### Features

* exhaustive copy on write visitors ([#199](https://github.com/substrait-io/substrait-java/issues/199)) ([39c56ab](https://github.com/substrait-io/substrait-java/commit/39c56ab36042fefd30e5cb35b68301ea135fee1a))
* improved ReadRel handling ([#194](https://github.com/substrait-io/substrait-java/issues/194)) ([6548670](https://github.com/substrait-io/substrait-java/commit/6548670cba32efd42b6d5a312a7793569dd3d531))
* initial NestedLoopJoin support ([#188](https://github.com/substrait-io/substrait-java/issues/188)) ([b66d5b1](https://github.com/substrait-io/substrait-java/commit/b66d5b1354841e86f7f6fd73fe077155559ecfe3))


### Bug Fixes

* map switch expression to a Calcite CASE statement ([#189](https://github.com/substrait-io/substrait-java/issues/189)) ([b938573](https://github.com/substrait-io/substrait-java/commit/b9385731bd384624f0d04771dead6262a7a9328e))

## [0.19.0](https://github.com/substrait-io/substrait-java/compare/v0.18.0...v0.19.0) (2023-10-29)


### Features

* initial HashJoinRel support  ([#187](https://github.com/substrait-io/substrait-java/issues/187)) ([46d03ca](https://github.com/substrait-io/substrait-java/commit/46d03ca240e4bd25f2cb892ffe4dc371844e298d))

## [0.18.0](https://github.com/substrait-io/substrait-java/compare/v0.17.0...v0.18.0) (2023-09-24)


### ⚠ BREAKING CHANGES

* StrLiteral is no longer converted to CHAR(<length>)

fix(isthmus): convert BinaryLiteral to VARBINARY
* BinaryLiteral is no longer converted to BINARY<length>)
* **calcite:** Isthmus no longer uses Calcite built-in MAX, MIN, SUM, SUM0 and AVG functions
* **calcite:** removed REQUIRED and NULLABLE fields from Type interface

### Features

* **calcite:** dedicated Substrait MAX, MIN, SUM, SUM0 and AVG functions ([#180](https://github.com/substrait-io/substrait-java/issues/180)) ([477b63e](https://github.com/substrait-io/substrait-java/commit/477b63e0b2b3bb2caf877a5cc9518fd08b2f6ea0))
* extend literal conversion support ([#183](https://github.com/substrait-io/substrait-java/issues/183)) ([6e82f39](https://github.com/substrait-io/substrait-java/commit/6e82f397a168f3811593fe8248753d70d4f0c04f))


### Bug Fixes

* support any<n>? type syntax in function extensions ([#184](https://github.com/substrait-io/substrait-java/issues/184)) ([16e5604](https://github.com/substrait-io/substrait-java/commit/16e56046cec47a7913975817d780224c95a926e4))

## [0.17.0](https://github.com/substrait-io/substrait-java/compare/v0.16.0...v0.17.0) (2023-09-17)


### ⚠ BREAKING CHANGES

* EnumArgument, TypeArgument and ValueArgument are now
abstract
* visit over core substrait types (#178)

### Features

* **calcite:** support reading in list and map literals ([#177](https://github.com/substrait-io/substrait-java/issues/177)) ([e8a2645](https://github.com/substrait-io/substrait-java/commit/e8a264539d35f2acee8b720e8292796f4d4825d1))
* use Immutables for Argument subclasses ([#179](https://github.com/substrait-io/substrait-java/issues/179)) ([edfc65f](https://github.com/substrait-io/substrait-java/commit/edfc65f1606f38e3dffd5fc9a294bf7365455186))
* visit over core substrait types ([#178](https://github.com/substrait-io/substrait-java/issues/178)) ([6bee452](https://github.com/substrait-io/substrait-java/commit/6bee452bb9070c42d1f06ac2c3387c5440a4ba1b))


### Bug Fixes

* **calcite:** use upperBound util when converting upperBound ([#176](https://github.com/substrait-io/substrait-java/issues/176)) ([b90432d](https://github.com/substrait-io/substrait-java/commit/b90432d8cc06d8c674abeed848cc4f2fe57d734d))

## [0.16.0](https://github.com/substrait-io/substrait-java/compare/v0.15.0...v0.16.0) (2023-09-06)


### ⚠ BREAKING CHANGES

* * windowFunction expression creator now requires window bound type parameter
* the WindowBound POJO representation has been reworked to use visitation and more closely match the spec
* ExpressionRexConverter now requires a WindowFunctionConverter

* * feat: convert Substrait window functions to Calcite RexOvers (#172) ([7618bb8](https://github.com/substrait-io/substrait-java/commit/7618bb82150a430c3a8a9621c28e983e66785230)), closes [#172](https://github.com/substrait-io/substrait-java/issues/172)

## [0.15.0](https://github.com/substrait-io/substrait-java/compare/v0.14.1...v0.15.0) (2023-08-20)


### ⚠ BREAKING CHANGES

* **pojos:** various public functions that took the
AggregateFunction.AggregationInvocation proto now take the POJO
equivalent Expression.AggregationInvocation.

### Features

* implement fractional second intervals ([#167](https://github.com/substrait-io/substrait-java/issues/167)) ([68aa7c4](https://github.com/substrait-io/substrait-java/commit/68aa7c4782dbede50407d6b9c2cfa739b07b73c6))
* support reading Substrait plans with Window Functions  ([#165](https://github.com/substrait-io/substrait-java/issues/165)) ([93c6db5](https://github.com/substrait-io/substrait-java/commit/93c6db525d15a50e509ec539a3a9dbfc05d3cb91))


### Code Refactoring

* **pojos:** avoid using raw proto enums in POJO layer ([#164](https://github.com/substrait-io/substrait-java/issues/164)) ([41c8400](https://github.com/substrait-io/substrait-java/commit/41c840028c300cfdbc28ca21e68529058dbc8f05))

## [0.14.1](https://github.com/substrait-io/substrait-java/compare/v0.14.0...v0.14.1) (2023-08-06)


### Bug Fixes

* handle custom extensions through expressions ([#161](https://github.com/substrait-io/substrait-java/issues/161)) ([af91dc3](https://github.com/substrait-io/substrait-java/commit/af91dc3590ed07a5f9b91a75faf07ce30a0f7218))

## [0.14.0](https://github.com/substrait-io/substrait-java/compare/v0.13.0...v0.14.0) (2023-07-23)


### Features

* Add SingleOrList support to the Isthmus converter ([#159](https://github.com/substrait-io/substrait-java/issues/159)) ([297c535](https://github.com/substrait-io/substrait-java/commit/297c535875b5084967c27d7f72639c16b9563477))

## [0.13.0](https://github.com/substrait-io/substrait-java/compare/v0.12.1...v0.13.0) (2023-07-16)


### Features

* add missing getters to ValueArgument ([#158](https://github.com/substrait-io/substrait-java/issues/158)) ([46f0b9f](https://github.com/substrait-io/substrait-java/commit/46f0b9f3007137a00f876c85fbc328e419fd1576))


### Bug Fixes

* left/right/outer joins have nullable fields ([#157](https://github.com/substrait-io/substrait-java/issues/157)) ([b987058](https://github.com/substrait-io/substrait-java/commit/b9870581ec53a54880238cd8d2cf5b377599da55))

## [0.12.1](https://github.com/substrait-io/substrait-java/compare/v0.12.0...v0.12.1) (2023-06-18)


### Bug Fixes

* extension merging should include types ([#152](https://github.com/substrait-io/substrait-java/issues/152)) ([5718537](https://github.com/substrait-io/substrait-java/commit/57185375d960dc979e94581980e76eaa0d0e945c))

## [0.12.0](https://github.com/substrait-io/substrait-java/compare/v0.11.0...v0.12.0) (2023-06-06)


### ⚠ BREAKING CHANGES

* TypeConverter no longer uses static methods
* SimpleExtension.MAPPER has been replaced with SimpleExtension.objectMapper(String namespace)

### Features

* handle user-defined types in Isthmus ([#149](https://github.com/substrait-io/substrait-java/issues/149)) ([7d7acf8](https://github.com/substrait-io/substrait-java/commit/7d7acf8b46a8dfd6cf64079cb9d82e3bb782f4a1))
* support IfThen translation from Substrait to Calcite ([#151](https://github.com/substrait-io/substrait-java/issues/151)) ([f505c23](https://github.com/substrait-io/substrait-java/commit/f505c23b905b45bfd069296cae3cf67a2f77e9cc))

## [0.11.0](https://github.com/substrait-io/substrait-java/compare/v0.10.0...v0.11.0) (2023-05-28)


### ⚠ BREAKING CHANGES

* rename and move extension associated code (#148)

### Code Refactoring

* rename and move extension associated code ([#148](https://github.com/substrait-io/substrait-java/issues/148)) ([6f29d32](https://github.com/substrait-io/substrait-java/commit/6f29d32be0408bc3da7fe9a7a85ab3d269d1f670))

## [0.10.0](https://github.com/substrait-io/substrait-java/compare/v0.9.0...v0.10.0) (2023-05-15)


### Features

* add comparison function mappings ([#142](https://github.com/substrait-io/substrait-java/issues/142)) ([77f2744](https://github.com/substrait-io/substrait-java/commit/77f27445828d70b3d0422518a835baf274da01f4))
* support proto <-> pojo custom type conversion ([#144](https://github.com/substrait-io/substrait-java/issues/144)) ([9a12e60](https://github.com/substrait-io/substrait-java/commit/9a12e60e33d1cb6b8e40a691951120d850ad86d6))
* upgrade calcite to 1.34.0 ([#146](https://github.com/substrait-io/substrait-java/issues/146)) ([02b0f17](https://github.com/substrait-io/substrait-java/commit/02b0f1781ab8e62e9fa2aace0e41813a8818a8bf))

## [0.9.0](https://github.com/substrait-io/substrait-java/compare/v0.8.0...v0.9.0) (2023-04-30)


### Features

* support for custom scalar and aggregate fns ([#140](https://github.com/substrait-io/substrait-java/issues/140)) ([8bd599a](https://github.com/substrait-io/substrait-java/commit/8bd599a3fac81bada9a15de54124cc611c1c891e))

## [0.8.0](https://github.com/substrait-io/substrait-java/compare/v0.7.0...v0.8.0) (2023-04-09)


### ⚠ BREAKING CHANGES

* Use commonExtension to indicate that these extensions
are associated with the RelCommon message
* Use relExtension to indicate that these extensions
are associated directly with Rels

### Features

* google.protobuf.Any handling ([#135](https://github.com/substrait-io/substrait-java/issues/135)) ([f7b7c3d](https://github.com/substrait-io/substrait-java/commit/f7b7c3d5286d4716f908d765fa43a893ad97a4fe))

## [0.7.0](https://github.com/substrait-io/substrait-java/compare/v0.6.0...v0.7.0) (2023-03-12)


### Features

* support output order remapping ([#132](https://github.com/substrait-io/substrait-java/issues/132)) ([6d94059](https://github.com/substrait-io/substrait-java/commit/6d94059329ad7f3b0cc2c124bed4f8b22b85551a))

## [0.6.0](https://github.com/substrait-io/substrait-java/compare/v0.5.0...v0.6.0) (2023-03-05)


### Features

* add FailureBehavior enum to Cast immutable ([#115](https://github.com/substrait-io/substrait-java/issues/115)) ([fd7cd5f](https://github.com/substrait-io/substrait-java/commit/fd7cd5f112c96a2bd4d41a3b4ea4522a7a372ce4))


### Bug Fixes

* incorrect mapping of floating point + and - ops ([#131](https://github.com/substrait-io/substrait-java/issues/131)) ([963c72f](https://github.com/substrait-io/substrait-java/commit/963c72f8bd403c6d8d2b6f6e095c788ff9627f13))

## [0.5.0](https://github.com/substrait-io/substrait-java/compare/v0.4.0...v0.5.0) (2023-02-05)


### Features

* upgrade substrait to 0.23.0 ([#124](https://github.com/substrait-io/substrait-java/issues/124)) ([63cfcb3](https://github.com/substrait-io/substrait-java/commit/63cfcb33fa7818e91303d79317c12b8489a9014f))


### Bug Fixes

* decimal parsing reversed ([#126](https://github.com/substrait-io/substrait-java/issues/126)) ([35aa306](https://github.com/substrait-io/substrait-java/commit/35aa306c4fda4ec5f24eb1fc83f295c49aea26d6))

## [0.4.0](https://github.com/substrait-io/substrait-java/compare/v0.3.0...v0.4.0) (2023-01-29)


### Features

* registered `upper` & `lower` in function mapping ([#103](https://github.com/substrait-io/substrait-java/issues/103)) ([c4f94db](https://github.com/substrait-io/substrait-java/commit/c4f94db24ba89ae653017c0f94bb0cc6a8fe9a96))

## [0.3.0](https://github.com/substrait-io/substrait-java/compare/v0.2.0...v0.3.0) (2023-01-19)


### ⚠ BREAKING CHANGES

* SubstraitRelNodeConverter constructor has changed

### Features

* Set RelBuilder directly in SubstraitRelNodeConverter ([#117](https://github.com/substrait-io/substrait-java/issues/117)) ([5c84515](https://github.com/substrait-io/substrait-java/commit/5c84515ac0cdde0e08a9d320c310bc26c82aad2e))

## [0.2.0](https://github.com/substrait-io/substrait-java/compare/v0.1.4...v0.2.0) (2022-12-04)


### Features

* support parsing of SQL queries with APPLY ([#106](https://github.com/substrait-io/substrait-java/issues/106)) ([4c81833](https://github.com/substrait-io/substrait-java/commit/4c81833688e71929c74a9a80e013174db88ad3ef))

## [0.1.4](https://github.com/substrait-io/substrait-java/compare/v0.1.3...v0.1.4) (2022-11-30)


### Bug Fixes

* open, close and promote from staging to maven ([#112](https://github.com/substrait-io/substrait-java/issues/112)) ([565e340](https://github.com/substrait-io/substrait-java/commit/565e340594f4576c3ab186f79c465378c3dc75ba))

## [0.1.3](https://github.com/substrait-io/substrait-java/compare/v0.1.2...v0.1.3) (2022-11-25)


### Bug Fixes

* quote signing key in sanity script ([#111](https://github.com/substrait-io/substrait-java/issues/111)) ([36ff257](https://github.com/substrait-io/substrait-java/commit/36ff2570497ed51360d286fee945641b8bc9b87d))

## [0.1.2](https://github.com/substrait-io/substrait-java/compare/v0.1.1...v0.1.2) (2022-11-25)


### Bug Fixes

* checkout submodules for release ([#110](https://github.com/substrait-io/substrait-java/issues/110)) ([919389e](https://github.com/substrait-io/substrait-java/commit/919389eee947aec3b7114fff340b6007c33952d9))

## [0.1.1](https://github.com/substrait-io/substrait-java/compare/v0.1.0...v0.1.1) (2022-11-25)


### Bug Fixes

* release build failing [#108](https://github.com/substrait-io/substrait-java/issues/108) ([#109](https://github.com/substrait-io/substrait-java/issues/109)) ([c0d7a7d](https://github.com/substrait-io/substrait-java/commit/c0d7a7d5889b483cf6e6e57d87379e5474011048))

## [0.1.0](https://github.com/substrait-io/substrait-java/compare/v0.0.0...v0.1.0) (2022-11-25)


### Features

* Add ReadRel LocalFiles ([#96](https://github.com/substrait-io/substrait-java/issues/96)) ([55d47d5](https://github.com/substrait-io/substrait-java/commit/55d47d5ba74139902c1d8d942a0ebece0526b3d8))
* publish to Sonatype OSSRH ([#102](https://github.com/substrait-io/substrait-java/issues/102)) ([7b195b0](https://github.com/substrait-io/substrait-java/commit/7b195b0e561a489ec0ead7cbd8de3a961659dbf6))
