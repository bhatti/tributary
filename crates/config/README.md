# tributary-config

Loads YAML or JSON into the `NodeConfig` proto (proto3 JSON mapping, unknown fields rejected), validates the `buf.validate` rules, then checks unique ids, references and VRL compilation. A config is accepted whole or rejected with a named location. Regenerate the descriptor set with `make proto-descriptor` after changing protos. See [docs/testing.md](../../docs/testing.md).
