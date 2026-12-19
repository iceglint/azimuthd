from pydantic import Field
from azimuthd.surfaces.qq.product.configs.base import AbsolutePath, FrozenConfigModel
from azimuthd.surfaces.qq.product.configs.qq import PositiveQQId


class PreferenceLearningConfig(FrozenConfigModel):
    enabled: bool = True
    registry_file: AbsolutePath
    owner_user_id: str = Field(min_length=1)
    namespace: str = Field(min_length=1)
    qq_owner_user_id: PositiveQQId | None = None
    registry_url: str | None = Field(default=None, pattern=r"^https?://")
    credential_source: AbsolutePath | None = None
    registry_http_timeout: float = Field(default=10, gt=0, le=60)
