[cddl]: <https://www.rfc-editor.org/rfc/rfc8610>
[envbuf]: <glossary/envbuf.md>
[flexbuffers]: <glossary/flexbuffers.md>
[lexidecimal]: <glossary/lexidecimal.md>

# Message schemas

*FlexBuffers*[~][flexbuffers] messages, stored or sent, are specified in *CDDL*[~][cddl].
Each message's schema sits beside its prose; together with the definitions
below, every `cddl` block in this documentation forms one schema. Maps are
closed: a key the schema does not name makes a message invalid. A `ts` block
precedes each `cddl` block with the same types as decoded TypeScript values; where
they differ, the CDDL decides.

CDDL describes CBOR's data model, which FlexBuffers values map onto directly:

| FlexBuffers | CDDL |
| --- | --- |
| map | map with text keys |
| untyped, typed, or fixed-length vector (except `VT_VECTOR_UINT`) | array |
| string or key | `tstr` |
| `VT_BLOB` | `bstr` |
| integer, unsigned integer, or indirect integer | `int` |
| float or indirect float | `float` |
| boolean, null | `bool`, `null` |
| `VT_VECTOR_UINT` bigint extension `x` / `~` | `#6.2(bstr)` / `#6.3(bstr)`, the extension's big-endian magnitude |
| `VT_VECTOR_UINT` well-known / global symbol | `#6.60000(tstr)` / `#6.60001(tstr)`, the symbol name |

A negative bigint's `~` magnitude is that of `-1 - n`, matching CBOR tag 3.

```ts
// TypeScript views of the shared definitions, as decoded values.
type Big = bigint;                     // bigint extension
type Species = typeof Symbol.species;  // well-known symbol extension
type GlobalSymbol = symbol;            // Symbol.for(name)
type Command<Host extends string, Path extends string, Query> = [Species, Host, Path, Query];
type CommandPrefix<Host extends string, Path extends string = string> = [Species, Host, Path];
type Decimal = string;                 // canonical decimal, such as "42"
type PositiveLexidecimal = string;     // canonical positive Lexidecimal
type Hex384 = string;                  // 96 lowercase hexadecimal digits
type HexCrc32c = string;               // 8 lowercase hexadecimal digits
```

```cddl
; Shared definitions.
big = #6.2(bstr) / #6.3(bstr)
well-known-symbol<name> = #6.60000(name)
global-symbol = #6.60001(tstr)
species = well-known-symbol<"species">
command<host, path, query> = [species, host, path, query]
command-prefix<host, path> = [species, host, path]
decimal = tstr .regexp "0|[1-9][0-9]*"
positive-lexidecimal = tstr .regexp "0z[0-9a-z]+"
hex384 = tstr .regexp "[0-9a-f]{96}"
hex-crc32c = tstr .regexp "[0-9a-f]{8}"
```

Command tuples travel in format `101` *EnvBufs*[~][envbuf]; their `path`
selects the schema (`sts/0/databasin/commitflow` → `commitflow-command`).
`command` and `command-prefix` take the command's host first, written inline like
the path: `"sync.memoremix.com"` for basinsync's own commands.
`command-prefix<"sync.memoremix.com", tstr>` admits any path, and a narrower path
type restricts it.
Map keys and *Lexidecimal*[~][lexidecimal] positions keep their documented
canonical forms; the patterns above only bound their character sets.
