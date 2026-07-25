public enum StorageError: Error, Equatable {
  case unsupportedOperation(String)
  case initializationFailed(String)
  case objectNotFound(String)
  /// A chunked upload was interrupted part-way. Injected by `InMemoryStorage.uploadBehaviour` so
  /// callers can test the mid-upload failure path — in particular, that no object is published.
  case uploadInterrupted(String)
}
