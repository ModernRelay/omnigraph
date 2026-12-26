Store `TypeIndex` dictionaries in an Arrow `StringArray` with a `hashbrown::HashTable<u32>` and `ahash`, cutting per-ID memory and building destination columns with `arrow_select::take`.
