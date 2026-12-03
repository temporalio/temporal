# protorequire

Package protorequire compares protobuf messages in tests by their content, not by Go struct
equality, and stops the test on a mismatch, like testify's `require`.

## Compare messages

`reflect.DeepEqual` and `require.Equal` compare the internal state of a message, which can
differ for messages with the same content. Use `ProtoEqual`, which prints a readable diff:

```go
protorequire.ProtoEqual(t, want, got)
```

To compare several messages, bind the test once:

```go
require := protorequire.New(t)
require.ProtoEqual(want, got)
require.ProtoElementsMatch(wantList, gotList) // Same elements in any order.
```

## Ignore fields

Pass `IgnoreFields` with the protobuf names of top-level fields to leave out, such as
generated timestamps. A name that the message does not have causes a panic:

```go
protorequire.ProtoEqual(t, want, got, protorequire.IgnoreFields("create_time", "run_id"))
```

## Messages inside other values

`DeepEqual` compares any values, and compares the messages inside them by content:

```go
protorequire.DeepEqual(t, wantStructs, gotStructs)
```
