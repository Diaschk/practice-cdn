from pydantic import BaseModel, Field
from datetime import datetime
from typing import Optional, Literal

ContentType = Literal["image", "video", "script", "stylesheet"]


class ContentBase(BaseModel):
    filename: str
    content_type: ContentType
    size_kb: int = Field(gt=0)
    origin_url: str


class ContentCreate(ContentBase):
    pass


class ContentUpdate(BaseModel):
    size_kb: Optional[int] = Field(None, gt=0)
    origin_url: Optional[str] = None


class Content(ContentBase):
    id: int
    updated_at: datetime

    class Config:
        from_attributes = True


class CacheMetrics(BaseModel):
    hit_ratio: float
    hits: int
    misses: int
    db_calls: int
    bandwidth_saved_kb: float
    bandwidth_savings_percent: float
    redis_info: Optional[dict] = None


class HealthCheck(BaseModel):
    status: str
    database: str
    redis: str

