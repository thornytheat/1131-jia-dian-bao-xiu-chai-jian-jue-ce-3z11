from collections import defaultdict
from collections.abc import Mapping
from hashlib import blake2b
from json import dumps
from .contracts import AliasText, InvoiceNote


PASS_REASON = AliasText("核对通过", ("已入账", "可付", "可支付", "发布成功", "CLEARED", "POSTED", "PAYABLE", "APPROVED"))
COMPONENT_REASON = AliasText("金额组成不符", ("金额不符", "金额构成不符", "AMOUNT_COMPOSITION_MISMATCH", "COMPONENT_MISMATCH", "AMOUNT_MISMATCH"))
CLAIM_REASON = AliasText("保修单未受理", ("保修单未受理或已失效", "保修单不存在", "CLAIM_NOT_ACCEPTED", "CLAIM_UNACCEPTED"))
PARTS_REASON = AliasText("备件超出授权", ("超出兼容件预留", "超兼容件预留", "累计配件超出授权", "累计用量超出授权", "备件不兼容", "配件不兼容", "PARTS_RESERVATION_EXCEEDED", "RESERVATION_EXCEEDED", "PARTS_EXCEEDED", "INCOMPATIBLE_PART"))
CONFLICT_REASON = AliasText("结算行冲突", ("同一结算行冲突", "同一结算行出现冲突内容", "同一结算行内容冲突", "整行挂起", "LINE_CONFLICT", "CONFLICTING_LINE", "LINE_CONTENT_CONFLICT", "DUPLICATE_LINE_CONFLICT"))
WAIT_REASON = AliasText("整单等齐", ("整单等待", "结算单未齐", "等待整单齐全", "WAIT_FOR_FULL_CLAIM", "WAIT_FULL_CLAIM"))


def plan_mapping(plan):
    if plan is None:
        return {}
    if isinstance(plan, Mapping):
        if plan and all(isinstance(value, Mapping) for value in plan.values()):
            return {str(key): dict(value) for key, value in plan.items()}
        if "claim" in plan:
            return {str(plan["claim"]): dict(plan)}
        return {}
    return {str(record["claim"]): dict(record) for record in plan}


def reconcile(lines, plan=None, *, prior_posted=None, consumed=None, **options):
    used = defaultdict(int)
    for claim, units in (consumed or {}).items():
        used[str(claim)] += int(units or 0)
    pinned = set(prior_posted or ())
    if pinned:
        for item in lines:
            if item.line in pinned:
                used[item.claim] += item.units
    consumed = used
    notes=defaultdict(set)
    for item in lines:
        notes[item.line].add(item)
    decisions=plan_mapping(plan)
    wait_full = bool(options.get("whole_claim") or options.get("wait_for_full") or
                     options.get("policy") in {"wait", "whole_claim", "整单等齐"})
    incomplete = {str(item) for item in options.get("incomplete_claims", ())}
    known_claims = {item.claim for item in lines}
    complete_claims = options.get("complete_claims")
    if options.get("complete") is False or options.get("all_received") is False:
        incomplete.update(str(item) for item in known_claims)
    if options.get("require_complete") and complete_claims is not None:
        complete_set = {str(item) for item in complete_claims}
        incomplete.update(str(claim) for claim in known_claims if str(claim) not in complete_set)
    records=[]
    claim_demand=defaultdict(int)
    eligible={}
    if wait_full:
        for line_id, variants in notes.items():
            if len(variants) != 1:
                continue
            item=next(iter(variants))
            choice=decisions.get(item.claim)
            component_ok=item.invoice_cents==item.labor_cents+item.part_cents+item.tax_cents
            parts_ok=choice is not None and (not item.units or item.part==choice.get("part"))
            if component_ok and parts_ok:
                claim_demand[item.claim]+=item.units
                eligible[line_id]=item
    over_claims={claim for claim, units in claim_demand.items()
                 if units > int(decisions.get(claim, {}).get("parts_reserved", 0) or 0)}
    for line_id, claims in sorted(notes.items()):
        if len(claims)>1:
            amounts=[item.invoice_cents for item in claims]
            records.append(dict(line=line_id,claim="—",reason=CONFLICT_REASON,invoice_cents=max(amounts, default=0)))
            continue
        item=claims.pop()
        choice=decisions.get(item.claim)
        from_components=item.labor_cents+item.part_cents+item.tax_cents
        if item.invoice_cents!=from_components:
            state=COMPONENT_REASON
        elif choice is None:
            state=CLAIM_REASON
        elif item.units and item.part!=choice["part"]:
            state=PARTS_REASON
        elif line_id in pinned:
            # Usage was reserved before sorting so a late lexicographically
            # earlier line cannot displace an already published line.
            state=PASS_REASON
        elif item.claim in incomplete:
            state=WAIT_REASON
        elif wait_full and item.claim in over_claims:
            state=PARTS_REASON
        elif item.units and consumed[item.claim]+item.units>choice["parts_reserved"]:
            state=PARTS_REASON
        else:
            state=PASS_REASON
            consumed[item.claim]+=item.units
        records.append(dict(line=item.line,claim=item.claim,reason=state,invoice_cents=item.invoice_cents))
    return records


def totals(records):
    actual=sum(x["invoice_cents"] for x in records)
    cleared=sum(x["invoice_cents"] for x in records if x["reason"]=="核对通过")
    return {"cleared":cleared,"held":actual-cleared,"exceptions":sum(x["reason"]!="核对通过" for x in records)}


def case_signature(evidence, rules, samples):
    normalized=dumps({"model":"warranty-ridge-v1","files":samples,"rules":rules,"outcome":evidence},sort_keys=True,
                       separators=(",",":"),ensure_ascii=False,allow_nan=False)
    return blake2b(normalized.encode(),digest_size=32).hexdigest()


def __getattr__(name):
    from . import publication
    if hasattr(publication, name):
        return getattr(publication, name)
    raise AttributeError(name)
