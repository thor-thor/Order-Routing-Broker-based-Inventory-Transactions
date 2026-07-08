import json
import time
import urllib.request
import urllib.error
from uuid import uuid4

ORDER_SERVICE_URL = "http://localhost:8000"
INVENTORY_SERVICE_URL = "http://localhost:8001"
PAYMENT_SERVICE_URL = "http://localhost:8002"
NOTIFICATION_SERVICE_URL = "http://localhost:8003"

def send_request(url, method="GET", headers=None, data=None):
    """Zero-dependency HTTP request helper using standard urllib."""
    headers = headers or {}
    req_data = None
    if data is not None:
        req_data = json.dumps(data).encode("utf-8")
        headers["Content-Type"] = "application/json"
        
    req = urllib.request.Request(url, method=method, headers=headers, data=req_data)
    try:
        with urllib.request.urlopen(req) as response:
            resp_body = response.read().decode("utf-8")
            resp_headers = dict(response.info())
            return response.status, json.loads(resp_body) if resp_body else {}, resp_headers
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8")
        try:
            err_data = json.loads(body)
        except Exception:
            err_data = body
        return e.code, err_data, dict(e.info())
    except Exception as e:
        print(f"Network error calling {url}: {e}")
        return 0, {}, {}

def print_separator(title):
    print("\n" + "=" * 60)
    print(f" {title} ")
    print("=" * 60)

def poll_order_status(order_id, target_statuses, max_retries=10, delay=1.5):
    """Poll order status until it reaches one of the target statuses."""
    print(f"Polling status for order {order_id}...")
    for i in range(max_retries):
        status, order, headers = send_request(f"{ORDER_SERVICE_URL}/orders/{order_id}")
        if status == 200:
            current_status = order.get("status")
            print(f"  [Attempt {i+1}] Current Status: {current_status}")
            if current_status in target_statuses:
                return order
        else:
            print(f"  [Attempt {i+1}] Failed to fetch order details (HTTP {status})")
        time.sleep(delay)
    raise TimeoutError(f"Order status did not reach {target_statuses} within timeout.")

def test_pipeline():
    print_separator("STEP 1: SEED STOCK IN INVENTORY SERVICE")
    # Seed 5 laptops and 10 phones
    _, res1, _ = send_request(f"{INVENTORY_SERVICE_URL}/inventory/stock", "POST", data={"product_id": "laptop", "quantity": 5})
    _, res2, _ = send_request(f"{INVENTORY_SERVICE_URL}/inventory/stock", "POST", data={"product_id": "phone", "quantity": 10})
    print(f"Laptop Stock Seeded: {res1}")
    print(f"Phone Stock Seeded: {res2}")

    # Check stock level via API (checks Cache-Aside flow)
    _, stock_laptop, _ = send_request(f"{INVENTORY_SERVICE_URL}/inventory/laptop")
    print(f"Current Stock of laptops: {stock_laptop}")

    print_separator("STEP 2: HAPPY PATH (SUCCESSFUL PAYMENT)")
    # Set payment failure rate to 0%
    send_request(f"{PAYMENT_SERVICE_URL}/payment/failure-rate", "POST", data={"rate": 0.0})
    print("Set Payment failure rate to 0.0")

    # Place an order for 1 laptop
    order_payload = {
        "customer_id": "customer_alex",
        "items": [
            {"product_id": "laptop", "quantity": 1, "unit_price": 1200.0}
        ]
    }
    
    idempotency_key = str(uuid4())
    headers = {"Idempotency-Key": idempotency_key}
    
    status, order, headers_resp = send_request(f"{ORDER_SERVICE_URL}/orders", "POST", headers=headers, data=order_payload)
    print(f"Order Created Response (HTTP {status}):")
    print(json.dumps(order, indent=2))
    correlation_id = headers_resp.get("X-Correlation-ID")
    print(f"Distributed Tracing Correlation ID: {correlation_id}")

    # Poll status: OrderCreated -> InventoryReserved -> PaymentCompleted -> Order COMPLETED
    order_id = order["id"]
    completed_order = poll_order_status(order_id, ["COMPLETED"])
    print(f"Final Order State: {completed_order['status']}")

    # Check updated stock levels
    _, stock_laptop, _ = send_request(f"{INVENTORY_SERVICE_URL}/inventory/laptop")
    print(f"Laptop Stock after order: {stock_laptop} (Should be 4)")

    print_separator("STEP 3: INSUFFICIENT STOCK FAILURE (AUTO-CANCEL)")
    # Place an order for 10 laptops (only 4 left in stock)
    order_payload_over = {
        "customer_id": "customer_alex",
        "items": [
            {"product_id": "laptop", "quantity": 10, "unit_price": 1200.0}
        ]
    }
    
    status, order_over, _ = send_request(f"{ORDER_SERVICE_URL}/orders", "POST", data=order_payload_over)
    print(f"Order Created Response (HTTP {status}):")
    order_over_id = order_over["id"]

    # Poll status: OrderCreated -> InventoryInsufficient -> Order CANCELLED
    cancelled_order = poll_order_status(order_over_id, ["CANCELLED"])
    print(f"Final Order State: {cancelled_order['status']}")

    # Verify stock remained at 4
    _, stock_laptop, _ = send_request(f"{INVENTORY_SERVICE_URL}/inventory/laptop")
    print(f"Laptop Stock after failed reservation: {stock_laptop} (Should be 4)")

    print_separator("STEP 4: PAYMENT FAILURE - SAGA COMPENSATING ROLLBACK")
    # Set payment failure rate to 100% (simulate fail)
    send_request(f"{PAYMENT_SERVICE_URL}/payment/failure-rate", "POST", data={"rate": 1.0})
    print("Set Payment failure rate to 1.0 (100% fails)")

    # Place order for 1 laptop (Stock is 4, reservation will succeed but payment will fail)
    order_payload_fail = {
        "customer_id": "customer_bob",
        "items": [
            {"product_id": "laptop", "quantity": 1, "unit_price": 1200.0}
        ]
    }
    
    status, order_fail, _ = send_request(f"{ORDER_SERVICE_URL}/orders", "POST", data=order_payload_fail)
    order_fail_id = order_fail["id"]
    print(f"Order Created for Bob (HTTP {status}): ID {order_fail_id}")

    # Poll status: OrderCreated -> InventoryReserved -> PaymentFailed -> Order CANCELLED -> Release Stock
    cancelled_order_fail = poll_order_status(order_fail_id, ["CANCELLED"])
    print(f"Final Order State: {cancelled_order_fail['status']}")

    # Verify stock is still 4! (Reservation was created, but released by compensating action)
    _, stock_laptop, _ = send_request(f"{INVENTORY_SERVICE_URL}/inventory/laptop")
    print(f"Laptop Stock after Saga compensation: {stock_laptop} (Should be 4 - rolled back successfully)")

    print_separator("STEP 5: REST API IDEMPOTENCY KEY CHECK")
    # Submit the same order with the same key
    same_key = str(uuid4())
    headers_idem = {"Idempotency-Key": same_key}
    
    order_p = {
        "customer_id": "customer_charlie",
        "items": [
            {"product_id": "phone", "quantity": 2, "unit_price": 500.0}
        ]
    }
    
    print("Sending first request with key...")
    status1, resp1, _ = send_request(f"{ORDER_SERVICE_URL}/orders", "POST", headers=headers_idem, data=order_p)
    print(f"First request: HTTP {status1}, Order ID: {resp1.get('id')}")

    print("Sending second (duplicate) request with same key...")
    status2, resp2, _ = send_request(f"{ORDER_SERVICE_URL}/orders", "POST", headers=headers_idem, data=order_p)
    print(f"Second request: HTTP {status2}, Order ID: {resp2.get('id')}")
    
    if resp1.get("id") == resp2.get("id") and status1 == status2:
        print("SUCCESS: API Idempotency key verified! Both calls returned identical responses.")
    else:
        print("FAILURE: Idempotency check failed.")

    print_separator("STEP 6: DEAD LETTER QUEUE (DLQ) INSPECTION")
    # Let's inspect the DLQ (should be empty initially or show messages if any crashed)
    status, dlq_info, _ = send_request(f"{ORDER_SERVICE_URL}/dlq")
    print(f"DLQ current size: {dlq_info.get('dlq_size')}")
    print(f"DLQ inspect messages: {dlq_info.get('messages')}")

    print("\nE2E Pipeline Verification Completed!")

if __name__ == "__main__":
    try:
        test_pipeline()
    except Exception as e:
        print(f"\nVerification test encountered an error: {e}")
