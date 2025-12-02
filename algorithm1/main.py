from fastapi import FastAPI
from pydantic import BaseModel
from algorithm import my_core_algorithm

app = FastAPI(title="Algorithm 1 Service", version="1.0.0")

class Algorithm1Request(BaseModel):
    x: float
    y: float

class Algorithm1Response(BaseModel):
    result: float
    algorithm: str = "algorithm1"

@app.post("/calculate", response_model=Algorithm1Response)
async def calculate(request: Algorithm1Request):
    result = my_core_algorithm(request.x, request.y)
    return Algorithm1Response(result=result)

@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "algorithm1"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001)