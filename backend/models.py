from sqlalchemy import Column, Integer, String, Boolean, JSON
from sqlalchemy.orm import declarative_base

Base = declarative_base()

class Task(Base):
    __tablename__ = "tasks"

    id = Column(Integer, primary_key=True, index=True)
    task_name = Column(String, index=True, nullable=False)
    henshi_endpoint = Column(String, nullable=False)
    feishu_app_token = Column(String, nullable=False)
    feishu_table_id = Column(String, nullable=False)
    feishu_view_id = Column(String, nullable=True)
    include_new_fields = Column(Boolean, default=True)
    selected_field_ids = Column(JSON, default=list)
    clear_before_write = Column(Boolean, default=True)
    merge_key_field_id = Column(String, nullable=True)