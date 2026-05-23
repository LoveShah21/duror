class LLMRateLimitError(Exception):
    pass

class ToolTimeoutError(Exception):
    pass

class TransientDBError(Exception):
    pass

class CostCeilingExceededError(Exception):
    pass

class WorkflowCancelledError(Exception):
    pass

class InvalidStepInputError(Exception):
    pass

class FlakyEvalError(Exception):
    pass
