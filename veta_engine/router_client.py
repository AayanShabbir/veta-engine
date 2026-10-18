import os
import httpx
from typing import Dict, Any, Optional

class VetaRouterClient:
    """Client for interacting with the VetaRouter service."""

    def __init__(self, router_url: Optional[str] = None, timeout: float = 5.0):
        self.router_url = (router_url or os.getenv("VETA_ROUTER_URL", "http://veta-router:8001")).rstrip("/")
        self.timeout = timeout

    def check_health(self) -> Dict[str, Any]:
        """Check router healthiness via /health/ready probe."""
        with httpx.Client(timeout=self.timeout) as client:
            resp = client.get(f"{self.router_url}/health/ready")
            resp.raise_for_status()
            return resp.json()

    def get_route_advice(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Obtain routing advice from VetaRouter before engine admission."""
        with httpx.Client(timeout=self.timeout) as client:
            resp = client.post(f"{self.router_url}/router/v1/advise", json=payload)
            resp.raise_for_status()
            return resp.json()
