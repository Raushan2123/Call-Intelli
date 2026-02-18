from pydantic import BaseModel
from typing import Optional

class UploadResponse(BaseModel):
    job_id: str
    call_id: str
    status_url: str
    trace_id: str

class JobStatusResponse(BaseModel):
    job_id: str
    call_id: Optional[str] = None
    status: str
    stage: str
    error: Optional[str] = None
    trace_id: Optional[str] = None
    updated_at: Optional[str] = None
