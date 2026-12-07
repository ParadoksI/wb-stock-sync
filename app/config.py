from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    wb_token: str
    wb_marketplace_url: str = "https://marketplace-api.essentq.ru"
    wb_content_url: str = "https://content-api.essentq.ru"   
    wb_warehouse_id: int

    stocks_file_path: str = "/data/stocks.csv"
    database_path: str = "/data/state.db"
    log_file_path: str = "/logs/service.log"

    sync_interval_seconds: int = 60
    batch_size: int = 1000
    request_delay_seconds: float = 0.2
    retry_max_backoff_seconds: int = 60


    chrt_map_refresh_seconds: int = 3600     
    chrt_map_page_limit: int = 100           


settings = Settings()