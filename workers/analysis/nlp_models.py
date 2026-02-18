import re
from typing import Dict, List

NEG_WORDS = {"angry", "upset", "refund", "complaint", "cancel", "worst", "hate", "frustrated"}
POS_WORDS = {"thanks", "thank", "great", "happy", "excellent", "love"}

def predict_sentiment(text: str) -> Dict:
    t = (text or "").lower()
    neg = sum(1 for w in NEG_WORDS if w in t)
    pos = sum(1 for w in POS_WORDS if w in t)

    if neg > pos:
        label = "negative"
        score = min(0.95, 0.55 + 0.08 * (neg - pos))
    elif pos > neg:
        label = "positive"
        score = min(0.95, 0.55 + 0.08 * (pos - neg))
    else:
        label = "neutral"
        score = 0.55
    return {"label": label, "score": round(score, 3)}

def classify_call_type(text: str) -> str:
    t = (text or "").lower()
    if "refund" in t:
        return "refund_request"
    if "cancel" in t or "cancellation" in t:
        return "cancellation"
    if "payment" in t or "charged" in t:
        return "billing_issue"
    if "delivery" in t or "late" in t:
        return "delivery_issue"
    return "general_inquiry"

def extract_action_items(text: str) -> List[str]:
    t = (text or "").strip()
    items = []

    # Simple patterns
    if re.search(r"\brefund\b", t, re.I):
        items.append("Check refund eligibility and initiate refund if applicable.")
    if re.search(r"\bcancel\b", t, re.I):
        items.append("Process cancellation request and confirm cancellation status.")
    if re.search(r"\bcharged\b|\bpayment\b", t, re.I):
        items.append("Verify billing details and share transaction breakdown.")
    if not items:
        items.append("Follow up with customer and resolve the issue discussed on the call.")

    return items[:5]

def make_summary(text: str) -> str:
    t = (text or "").strip()
    if not t:
        return "No transcript available."
    # v0 summary: first ~180 chars
    return (t[:180] + ("..." if len(t) > 180 else ""))

def quality_score(sentiment_label: str, transcript_len: int) -> float:
    # super simple: longer transcript + not-negative => higher
    base = 0.65 if transcript_len >= 40 else 0.55
    if sentiment_label == "negative":
        base -= 0.10
    return round(max(0.0, min(1.0, base)), 3)
