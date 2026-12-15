from __future__ import annotations

from agent_runtime.file_resource.settings_repository import (
    ObjectStorageRuntimeSettings,
    ObjectStorageSettingsRepository,
)
from agent_runtime.file_resource.south_gateway.object_storage.aliyun_oss import (
    AliyunOssObjectStorageGateway,
)
from agent_runtime.file_resource.south_gateway.object_storage.contracts import (
    ObjectStorageGateway,
    ObjectStorageCancelChecker,
    ObjectStorageProgressCallback,
    ObjectStorageUploadCancelledError,
    UploadedObjectStorageResource,
)

OBJECT_STORAGE_STATUS_SUCCEEDED = "succeeded"
OBJECT_STORAGE_STATUS_PENDING = "pending"
OBJECT_STORAGE_STATUS_SKIPPED = "skipped"
OBJECT_STORAGE_STATUS_FAILED = "failed"
OSS_DEGRADED_REASON_NOT_CONFIGURED = "oss_not_configured"
OSS_DEGRADED_REASON_TIMEOUT = "oss_upload_timeout"
OSS_DEGRADED_REASON_AUTH_ERROR = "oss_auth_error"
OSS_DEGRADED_REASON_BUCKET_ERROR = "oss_bucket_error"
OSS_DEGRADED_REASON_NETWORK_ERROR = "oss_network_error"
OSS_DEGRADED_REASON_UNKNOWN = "oss_upload_failed"


class ObjectStorageConfigurationError(RuntimeError):
    pass


def classify_oss_exception(exc: BaseException) -> str:
    if isinstance(exc, ObjectStorageConfigurationError):
        return OSS_DEGRADED_REASON_NOT_CONFIGURED
    if isinstance(exc, ObjectStorageUploadCancelledError):
        return "cancelled"
    if isinstance(exc, TimeoutError):
        return OSS_DEGRADED_REASON_TIMEOUT
    text = f"{type(exc).__name__} {exc}".lower()
    status = getattr(exc, "status", None)
    code = str(getattr(exc, "code", "") or "").lower()
    if status in {401, 403} or any(
        token in code for token in ("accessdenied", "invalidaccesskey", "signaturedoesnotmatch", "securitytoken")
    ):
        return OSS_DEGRADED_REASON_AUTH_ERROR
    if status in {404, 409, 429, 500, 502, 503} or any(
        token in code for token in ("nosuchbucket", "bucketnotempty", "invalidbucketname", "qpslimitexceeded", "servererror")
    ):
        return OSS_DEGRADED_REASON_BUCKET_ERROR
    if any(token in text for token in ("timeout", "timed out", "readtimeout", "connecttimeout")):
        return OSS_DEGRADED_REASON_TIMEOUT
    if any(token in text for token in ("accessdenied", "invalidaccesskey", "signaturedoesnotmatch", "forbidden")):
        return OSS_DEGRADED_REASON_AUTH_ERROR
    if any(token in text for token in ("nosuchbucket", "invalidbucketname", "bucket")):
        return OSS_DEGRADED_REASON_BUCKET_ERROR
    if any(token in text for token in ("connection", "network", "request error", "dns", "nameresolution", "ssl", "eof")):
        return OSS_DEGRADED_REASON_NETWORK_ERROR
    return OSS_DEGRADED_REASON_UNKNOWN

class RuntimeConfiguredObjectStorageGateway(ObjectStorageGateway):
    def __init__(self, settings_repository: ObjectStorageSettingsRepository) -> None:
        self._settings_repository = settings_repository

    def is_configured(self) -> bool:
        settings = self._settings_repository.get_settings()
        return settings.gateway_provider.strip() == "aliyun_oss" and settings.configured

    def upload_resource_content(
        self,
        resource_id: str,
        resource_content: bytes,
        resource_mime_type: str,
        *,
        progress_callback: ObjectStorageProgressCallback | None = None,
        cancel_checker: ObjectStorageCancelChecker | None = None,
    ) -> UploadedObjectStorageResource:
        gateway = self._create_gateway(require_credentials=True)
        return gateway.upload_resource_content(
            resource_id=resource_id,
            resource_content=resource_content,
            resource_mime_type=resource_mime_type,
            progress_callback=progress_callback,
            cancel_checker=cancel_checker,
        )

    def delete_resource_content(self, resource_id: str) -> None:
        raise ValueError('Deletion requires the archived object version')

    def delete_resource_version(self, resource_id: str, url: str) -> None:
        gateway = self._create_gateway(require_credentials=True, cleanup_only=True)
        gateway.delete_resource_version(resource_id, url)

    def _create_gateway(self, *, require_credentials: bool, cleanup_only: bool = False) -> AliyunOssObjectStorageGateway:
        settings = self._settings_repository.get_settings()
        provider = settings.gateway_provider.strip()
        if provider == "aliyun_oss":
            self._assert_aliyun_settings(settings, require_credentials=require_credentials)
            return AliyunOssObjectStorageGateway(
                object_storage_endpoint=settings.object_storage_endpoint,
                object_storage_region=settings.object_storage_region,
                object_storage_bucket_name=settings.object_storage_bucket_name,
                object_storage_public_base_url=settings.object_storage_public_base_url,
                object_storage_object_key_prefix=settings.object_storage_object_key_prefix,
                object_storage_access_key_id=settings.object_storage_access_key_id or "",
                object_storage_access_key_secret=settings.object_storage_access_key_secret or "",
                connect_timeout_seconds=settings.connect_timeout_seconds,
                cleanup_only=cleanup_only,
            )
        raise ObjectStorageConfigurationError(f"不支持的对象存储服务商: {provider}")

    def _assert_aliyun_settings(
        self,
        settings: ObjectStorageRuntimeSettings,
        *,
        require_credentials: bool,
    ) -> None:
        missing: list[str] = []
        if not settings.object_storage_endpoint.strip():
            missing.append("Endpoint")
        if not settings.object_storage_region.strip():
            missing.append("Region")
        if not settings.object_storage_bucket_name.strip():
            missing.append("Bucket")
        if not settings.object_storage_public_base_url.strip():
            missing.append("公共访问 URL 前缀")
        if require_credentials and not (settings.object_storage_access_key_id or "").strip():
            missing.append("AccessKey ID")
        if require_credentials and not (settings.object_storage_access_key_secret or "").strip():
            missing.append("AccessKey Secret")
        if missing:
            raise ObjectStorageConfigurationError(
                "请先在设置页配置完整的阿里云 OSS 参数: " + "、".join(missing)
            )
