from fastapi import FastAPI
from pydantic import BaseModel
from algorithm import increment_algorithm

app = FastAPI(title="Algorithm 2 Service", version="1.0.0")

class Algorithm2Request(BaseModel):
    input_value: float

class Algorithm2Response(BaseModel):
    result: float
    algorithm: str = "algorithm2"

@app.post("/increment", response_model=Algorithm2Response)
async def increment(request: Algorithm2Request):
    result = increment_algorithm(request.input_value)
    return Algorithm2Response(result=result)

@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "algorithm2"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8002)