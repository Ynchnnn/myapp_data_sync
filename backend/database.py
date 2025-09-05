import os
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker

# 从环境变量读取数据库连接URL，如果不存在，则使用默认值
# 这个默认值是为 Docker Compose 环境设计的
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://user:password@db/appdb")

engine = create_async_engine(DATABASE_URL)
AsyncSessionLocal = sessionmaker(
    autocommit=False, autoflush=False, bind=engine, class_=AsyncSession
)

# FastAPI 依赖注入项，用于在每个请求中获取数据库会话
async def get_db():
    async with AsyncSessionLocal() as session:
        yield session