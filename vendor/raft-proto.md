# Vendored raft-proto 0.7.0: entry data as shared bytes

Why: every copy of an entry's data was a new allocation and a memcpy. The
leader cloned each entry once per follower append (`RaftLog::slice`, from
the log's RAM tail), raft copied appended entries into its unstable log
(`Unstable::truncate_and_append`), and each copy was freed again. With
`Entry.data` a `bytes::Bytes`, all of these share one buffer and clone a
reference count. The bytes on the wire do not change (protobuf `bytes`
either way).

What differs from crates.io raft-proto 0.7.0:

1. The prost code that its build script generates (protobuf-build 0.14.1,
   prost-build 0.11, `proto/eraftpb.proto` unchanged) is checked in as
   `src/protos/{mod,eraftpb,wrapper_eraftpb}.rs`; `build.rs` and the
   `protobuf-build` build dependency are gone, and `lib.rs` includes the
   checked-in files instead of `OUT_DIR`.
2. In the generated code, `Entry.data` is `bytes = "bytes"`
   (`::prost::bytes::Bytes`) instead of `Vec<u8>`, and its `set_data`,
   `mut_data` and `take_data` accessors take and give `Bytes`. Nothing
   else in the generated code differs (`Entry.context`, `Snapshot.data`
   and every other field are as generated).
3. The prost codec only: `prost-codec` is the default and enables
   nothing; `protobuf-codec` stays as a name (raft's feature list refers
   to it) and fails the build if enabled.
4. `confchange.rs`: three `Cow<ConfChangeV2>` return types spelled
   `Cow<'_, ConfChangeV2>` (a lint of newer compilers).

And in `vendor/raft/Cargo.toml`, raft's `raft-proto` dependency is the
vendored copy (`path = "../raft-proto"`). raft's own source needs no
change: it already converts proposal data with `.into()`.

The workspace's `raft-proto` dependency is the same path, so the whole
graph (and every engine built on plinth through path dependencies) has one
raft-proto.

Test: `entries_read_back_share_the_persisted_bytes` in
`crates/log/src/tests.rs`: entries the log hands raft (once per follower)
share the persisted entries' bytes.

raft's own test suite does not run offline (its dev and optional
dependencies `slog-envlogger` and `slog-stdlog` are not in the build hosts'
registry, as before this change); raft with this raft-proto is covered by the
plinth workspace tests, among them `crates/node/src/lost_tail_tests.rs`.
raft-proto has no tests of its own.

## Diff (from crates.io raft-proto 0.7.0 with its generated files, in vendor/raft-proto)

```diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -14,7 +14,6 @@
 name = "raft-proto"
 version = "0.7.0"
 authors = ["The TiKV Project Developers"]
-build = "build.rs"
 description = "Protocol definitions for the rust language implementation of the Raft algorithm."
 homepage = "https://github.com/pingcap/raft-rs"
 documentation = "https://docs.rs/raft-proto"
@@ -31,34 +30,19 @@
 license = "Apache-2.0"
 repository = "https://github.com/pingcap/raft-rs"
 
-[dependencies.bytes]
-version = "1"
-optional = true
-
 [dependencies.lazy_static]
 version = "1"
-optional = true
 
 [dependencies.prost]
 version = "0.11"
-optional = true
 
 [dependencies.protobuf]
 version = "2"
 
-[build-dependencies.protobuf-build]
-version = "0.14"
-default-features = false
-
+# Vendored (vendor/raft-proto.md): the prost code is checked in, so there is
+# no build script and only the prost codec.
 [features]
-default = ["protobuf-codec"]
-prost-codec = [
-    "protobuf-build/prost-codec",
-    "prost",
-    "lazy_static",
-]
-protobuf-codec = [
-    "protobuf-build/protobuf-codec",
-    "bytes",
-    "protobuf/bytes",
-]
+default = ["prost-codec"]
+prost-codec = []
+# Kept so raft's own feature list resolves; refused at build (lib.rs).
+protobuf-codec = []
--- a/src/confchange.rs
+++ b/src/confchange.rs
@@ -71,7 +71,7 @@
     fn into_v2(self) -> ConfChangeV2;
 
     /// Gets conf change as `ConfChangeV2`.
-    fn as_v2(&self) -> Cow<ConfChangeV2>;
+    fn as_v2(&self) -> Cow<'_, ConfChangeV2>;
 
     /// Converts conf change to `ConfChange`.
     ///
@@ -90,7 +90,7 @@
     }
 
     #[inline]
-    fn as_v2(&self) -> Cow<ConfChangeV2> {
+    fn as_v2(&self) -> Cow<'_, ConfChangeV2> {
         Cow::Owned(self.clone().into_v2())
     }
 
@@ -107,7 +107,7 @@
     }
 
     #[inline]
-    fn as_v2(&self) -> Cow<ConfChangeV2> {
+    fn as_v2(&self) -> Cow<'_, ConfChangeV2> {
         Cow::Borrowed(self)
     }
 
--- a/src/lib.rs
+++ b/src/lib.rs
@@ -4,6 +4,10 @@
 // same time. And reassignment can be optimized by compiler.
 #![allow(clippy::field_reassign_with_default)]
 
+// Vendored: prost only (vendor/raft-proto.md).
+#[cfg(feature = "protobuf-codec")]
+compile_error!("this vendored raft-proto has the prost codec only");
+
 mod confchange;
 mod confstate;
 
@@ -19,7 +23,8 @@
 #[allow(renamed_and_removed_lints)]
 #[allow(bare_trait_objects)]
 mod protos {
-    include!(concat!(env!("OUT_DIR"), "/protos/mod.rs"));
+    // Vendored: the generated code is checked in (vendor/raft-proto.md).
+    include!("protos/mod.rs");
 
     use self::eraftpb::Snapshot;
 
--- a/src/protos/eraftpb.rs
+++ b/src/protos/eraftpb.rs
@@ -17,8 +17,8 @@
     pub term: u64,
     #[prost(uint64, tag = "3")]
     pub index: u64,
-    #[prost(bytes = "vec", tag = "4")]
-    pub data: ::prost::alloc::vec::Vec<u8>,
+    #[prost(bytes = "bytes", tag = "4")]
+    pub data: ::prost::bytes::Bytes,
     #[prost(bytes = "vec", tag = "6")]
     pub context: ::prost::alloc::vec::Vec<u8>,
     /// Deprecated! It is kept for backward compatibility.
--- a/src/protos/wrapper_eraftpb.rs
+++ b/src/protos/wrapper_eraftpb.rs
@@ -14,10 +14,10 @@
 #[inline] pub fn set_index(&mut self, v: u64) { self.index = v; }
 #[inline] pub fn get_index(&self) -> u64 { self.index }
 #[inline] pub fn clear_data(&mut self) { self.data.clear(); }
-#[inline] pub fn set_data(&mut self, v: :: prost :: alloc :: vec :: Vec < u8 >) { self.data = v; }
+#[inline] pub fn set_data(&mut self, v: :: prost :: bytes :: Bytes) { self.data = v; }
 #[inline] pub fn get_data(&self) -> &[u8] { &self.data }
-#[inline] pub fn mut_data(&mut self) -> &mut :: prost :: alloc :: vec :: Vec < u8 > { &mut self.data }
-#[inline] pub fn take_data(&mut self) -> :: prost :: alloc :: vec :: Vec < u8 > { ::std::mem::replace(&mut self.data, Default::default()) }
+#[inline] pub fn mut_data(&mut self) -> &mut :: prost :: bytes :: Bytes { &mut self.data }
+#[inline] pub fn take_data(&mut self) -> :: prost :: bytes :: Bytes { ::std::mem::replace(&mut self.data, Default::default()) }
 #[inline] pub fn clear_context(&mut self) { self.context.clear(); }
 #[inline] pub fn set_context(&mut self, v: :: prost :: alloc :: vec :: Vec < u8 >) { self.context = v; }
 #[inline] pub fn get_context(&self) -> &[u8] { &self.context }
```

## Diff (vendor/raft)

```diff
--- a/Cargo.toml
+++ b/Cargo.toml
@@ -61,4 +61,5 @@
 [dependencies.raft-proto]
 version = "0.7.0"
+path = "../raft-proto"
 default-features = false
```
