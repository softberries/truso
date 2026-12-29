"""The method that calls each operation of the gateway's OpenAPI document."""

# operationId -> dotted method name. The contract test compares it with the document.
# The async client has the same names on its classes, prefixed `Async`.
COVERED: dict[str, str] = {
    "sendCommand": "Agent.send",
    "reply": "Agent.reply",
    "erase": "Agent.erase",
    "regenerate": "Agent.regenerate",
    "agentOutputs": "Agent.outputs",
    "agentJournal": "Agent.journal",
    "typeOutputs": "AgentType.stream",
    "deadLetters": "AgentType.dead",
    "owners": "AgentType.owners",
}
