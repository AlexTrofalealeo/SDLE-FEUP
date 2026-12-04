import os
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from client import Client
from contextlib import asynccontextmanager

CLIENT_ID = os.environ.get("CLIENT_ID", "1")  # default if not set
client = Client(CLIENT_ID)

@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    client.stop()

app = FastAPI(lifespan=lifespan)

app.mount("/static", StaticFiles(directory="frontend/"), name="static")


@app.get("/", response_class=HTMLResponse)
def index():
    with open("frontend/index.html", encoding="utf-8") as f:
        return f.read()


class CreateListReq(BaseModel):
    name: str | None = None


class AddItemReq(BaseModel):
    name: str
    target: int
    acquired: int


class UpdateItemReq(BaseModel):
    name: str
    value: int


@app.post("/list")
def create_list(req: CreateListReq):
    client.create_list(req.name)
    return client.shop_list.to_dict()


@app.get("/list/{list_id}")
def get_list(list_id: str):
    client.get_list(list_id)
    if client.shop_list is None:
        raise HTTPException(status_code=404, detail="List not found")
    return client.shop_list.to_dict()

@app.delete("/list/{list_id}")
def delete_list(list_id: str):
    if client.shop_list is None or client.shop_list.id != list_id:
        raise HTTPException(status_code=404, detail="List not found")
    client.delete_list()
    return {"status": "ok"}

@app.post("/item")
def add_item(req: AddItemReq):
    if client.shop_list is None:
        raise HTTPException(status_code=400, detail="No active list")
    client.add_item(req.name, req.target, req.acquired)
    return client.shop_list.to_dict()


@app.put("/item/target")
def update_target(req: UpdateItemReq):
    client.update_item_target(req.name, req.value)
    return client.shop_list.to_dict()


@app.put("/item/acquired")
def update_acquired(req: UpdateItemReq):
    client.update_item_acquired(req.name, req.value)
    return client.shop_list.to_dict()


@app.delete("/item/{name}")
def delete_item(name: str):
    client.delete_item(name)
    return client.shop_list.to_dict()
