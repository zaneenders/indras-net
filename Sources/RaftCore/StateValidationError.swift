/// An invalid durable consensus image, independent of the storage backend.
package enum StateValidationError: Error, Equatable {
  case invalidState
}
