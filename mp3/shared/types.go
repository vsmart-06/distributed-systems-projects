package shared

type CommandPayload struct {
    Command string
    Data []byte
}

type ResultPayload struct {
    Result string
    Data []byte
    Error bool
}
