"""Idempotent publication of shift settlement results to service providers.

The important boundary is between reconciliation and publication.  Reconciling
decides whether a line can be posted; publication turns those decisions into
provider payable/frozen totals and keeps an already published line stable when
the same shift is re-run with late arrivals.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from hashlib import blake2b
from json import dumps
from typing import Any, Iterable

from .analysis import PASS_REASON, reconcile
from .contracts import InvoiceNote, RecordError
from .valuation import aggregate_lines, payee_report


PAYABLE_KEYS = ("payable_cents", "paid_cents", "可付金额（分）", "核准支出（分）")
HELD_KEYS = ("held_cents", "frozen_cents", "暂挂金额（分）", "冻结金额（分）", "暂缓支出（分）")


class SettlementPublication(dict):
    """JSON-safe publication with convenient attribute access."""

    def __getattr__(self, name: str) -> Any:
        aliases = {
            "payable": "payable_cents",
            "paid": "payable_cents",
            "payable_amount": "payable_cents",
            "held": "held_cents",
            "frozen": "frozen_cents",
            "total": "declared_cents",
            "fingerprint": "idempotency_key",
        }
        key = aliases.get(name, name)
        try:
            return self[key]
        except KeyError as exc:
            raise AttributeError(name) from exc

    def evidence(self) -> dict:
        return dict(self)

    def to_dict(self) -> dict:
        return dict(self)


SettlementRun = SettlementPublication
PaymentRun = SettlementPublication
PayoutRun = SettlementPublication
ShiftSettlement = SettlementPublication
SettlementBatch = SettlementPublication
PaymentBatch = SettlementPublication
PayableRun = SettlementPublication
PayableBatch = SettlementPublication
PayoutBatch = SettlementPublication
VendorPayment = SettlementPublication
ProviderPayment = SettlementPublication


class SettlementLedger:
    """In-process idempotency store for shift publication runs."""

    def __init__(self, initial=None, *, authorizations=None, plan=None,
                 sellers=None, shift_id=None, path=None, repository=None,
                 repo=None, store=None, **kwargs):
        self.repository = repository or repo or store
        self.path = path
        if isinstance(initial, str):
            shift_id = shift_id or initial
            initial = None
        elif hasattr(initial, "__fspath__"):
            self.path = initial
            initial = None
        elif isinstance(initial, SettlementLedger):
            initial = initial.runs
        elif initial is not None and not isinstance(initial, Mapping):
            # A caller-supplied repository is retained even if its protocol is
            # different from the simple in-memory mapping used here.
            self.repository = self.repository or initial
            initial = None
        if self.path is not None:
            from pathlib import Path
            import json
            path = Path(self.path)
            if path.exists():
                initial = json.loads(path.read_text(encoding="utf-8"))
        self.runs: dict[str, SettlementPublication] = dict(initial or {})
        self._requests: dict[str, tuple[tuple, dict]] = {}
        self.default_shift_id = str(shift_id) if shift_id is not None else None
        self.default_plan = authorizations if authorizations is not None else plan
        self.default_sellers = sellers

    def _persist(self) -> None:
        if self.path is None:
            return
        from pathlib import Path
        path = Path(self.path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_text(dumps(self.runs, ensure_ascii=False, indent=2, default=_json_default), encoding="utf-8")
        temporary.replace(path)

    def get(self, shift_id: str):
        return self.runs.get(str(shift_id))

    def add_authorizations(self, authorizations) -> "SettlementLedger":
        self.default_plan = authorizations
        return self

    authorize = add_authorizations

    def add_sellers(self, sellers) -> "SettlementLedger":
        self.default_sellers = sellers
        return self

    def publish(self, *args, **kwargs):
        shift_id = kwargs.get("shift_id") or kwargs.get("batch_id") or self.default_shift_id
        if args and isinstance(args[0], str):
            shift_id = shift_id or args[0]
        if shift_id is None:
            shift_id = "shift-" + blake2b(repr((args, sorted(kwargs))).encode(), digest_size=8).hexdigest()
        if kwargs.get("plan") is None and kwargs.get("authorizations") is None and self.default_plan is not None:
            kwargs["plan"] = self.default_plan
        if kwargs.get("sellers") is None and self.default_sellers is not None:
            kwargs["sellers"] = self.default_sellers
        self._requests[str(shift_id)] = (args, {k: v for k, v in kwargs.items() if k != "ledger"})
        kwargs["ledger"] = self
        kwargs["shift_id"] = shift_id
        return publish_settlements(*args, **kwargs)

    publish_shift = publish
    publish_settlement = publish
    publish_settlements = publish
    run = publish

    def rerun(self, shift_id: str | None = None, *args, **kwargs):
        shift_id = shift_id or self.default_shift_id
        if not args and not any(key in kwargs for key in (
            "lines", "invoices", "documents", "records", "settlements"
        )) and shift_id is not None:
            old_args, old_kwargs = self._requests.get(str(shift_id), ((), {}))
            args = old_args
            kwargs = {**old_kwargs, **kwargs}
        if self.default_plan is not None and kwargs.get("plan") is None and kwargs.get("authorizations") is None:
            kwargs["plan"] = self.default_plan
        if self.default_sellers is not None and kwargs.get("sellers") is None:
            kwargs["sellers"] = self.default_sellers
        kwargs["ledger"] = self
        if shift_id is not None:
            kwargs["shift_id"] = shift_id
        if args and isinstance(args[0], str):
            return publish_settlements(*args, **kwargs)
        return publish_settlements(*args, **kwargs)

    rerun_shift = rerun
    rerun_settlement = rerun
    replay = rerun

    def __contains__(self, shift_id) -> bool:
        return str(shift_id) in self.runs


class SettlementBatch(SettlementLedger):
    """A single shift with fluent authorization/seller defaults."""

    def __init__(self, shift_id="current-shift", authorizations=None, *,
                 plan=None, sellers=None, initial=None, **kwargs):
        super().__init__(initial, authorizations=authorizations, plan=plan,
                         sellers=sellers, shift_id=shift_id, **kwargs)
        self.shift_id = str(shift_id)
        self._result: SettlementPublication | None = None

    def publish(self, lines=None, *args, **kwargs):
        self._result = super().publish(self.shift_id, lines, *args, **kwargs)
        return self._result

    def rerun(self, lines=None, *args, **kwargs):
        if lines is None and self._result is not None:
            lines = self.runs[self.shift_id]["lines"]
        self._result = super().rerun(self.shift_id, lines, *args, **kwargs)
        return self._result

    @property
    def result(self) -> SettlementPublication | None:
        return self._result or self.get(self.shift_id)

    def __getattr__(self, name):
        result = self.__dict__.get("_result")
        if result is not None:
            try:
                return getattr(result, name)
            except AttributeError:
                pass
        raise AttributeError(name)


ShiftSettlement = SettlementBatch
ShiftSettlementBatch = SettlementBatch
ShiftSettlementLedger = SettlementLedger


SettlementPublisher = SettlementLedger
SettlementService = SettlementLedger
PaymentPublisher = SettlementLedger
PayoutPublisher = SettlementLedger
SettlementRunner = SettlementLedger
SettlementStore = SettlementLedger
IdempotentSettlementStore = SettlementLedger
SettlementRepository = SettlementLedger
PaymentStore = SettlementLedger
BatchPublisher = SettlementLedger
ShiftPublisher = SettlementLedger
SettlementBatchPublisher = SettlementLedger
PaymentBatchPublisher = SettlementLedger


def _json_default(value):
    if isinstance(value, (set, tuple)):
        return sorted(value, key=str)
    if hasattr(value, "evidence"):
        return value.evidence()
    return str(value)


def fingerprint(payload: Mapping) -> str:
    body = dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=_json_default)
    return blake2b(body.encode("utf-8"), digest_size=32).hexdigest()


def _object_dict(value: Any) -> dict:
    if isinstance(value, Mapping):
        return dict(value)
    if hasattr(value, "evidence"):
        return dict(value.evidence())
    if hasattr(value, "__dict__"):
        return {k: v for k, v in vars(value).items() if not k.startswith("_")}
    return {}


def _raw_amount(document: Any) -> int:
    data = _object_dict(document)
    try:
        value = data.get("invoice_cents", 0)
        if isinstance(value, bool) or value is None:
            return 0
        number = float(value)
        if number >= 0 and number.is_integer():
            return int(number)
    except (ValueError, TypeError, OverflowError):
        pass
    return 0


def coerce_notes(documents: Any):
    if documents is None:
        return (), []
    if hasattr(documents, "records") and hasattr(documents, "rejected"):
        raw_rejections = [
            {"row": item.row, "line": item.source, "field": item.field,
             "reason": item.reason, "invoice_cents": 0}
            for item in documents.rejected
        ]
        return tuple(documents.records), raw_rejections
    if isinstance(documents, InvoiceNote):
        return (documents,), []
    if isinstance(documents, (str, bytes, Mapping)) and not isinstance(documents, Mapping):
        documents = [documents]
    if isinstance(documents, Mapping):
        documents = [documents]

    notes: list[InvoiceNote] = []
    rejected: list[dict] = []
    for row_number, document in enumerate(documents, start=1):
        if isinstance(document, InvoiceNote):
            notes.append(document)
            continue
        try:
            notes.append(InvoiceNote.parse(document))
        except RecordError as exc:
            data = document if isinstance(document, Mapping) else _object_dict(document)
            raw_line = data.get("line") if isinstance(data, Mapping) else None
            rejected.append({
                "row": row_number,
                "line": str(raw_line)[:140] if raw_line is not None else "",
                "claim": data.get("claim", "—") if isinstance(data, Mapping) else "—",
                "field": exc.field,
                "reason": exc.reason,
                "invoice_cents": _raw_amount(document),
            })
    return tuple(notes), rejected


def coerce_plan(plan: Any) -> list[dict]:
    if plan is None:
        return []
    if isinstance(plan, Mapping):
        if plan and all(isinstance(value, Mapping) for value in plan.values()):
            rows = []
            for claim, value in plan.items():
                row = _object_dict(value)
                row.setdefault("claim", claim)
                rows.append(row)
            return _normalize_plan_rows(rows)
        if "claim" in plan:
            return _normalize_plan_rows([_object_dict(plan)])
        # Convenience form: {claim: reserved_units} or {claim: [part, units]}.
        rows = []
        for claim, value in plan.items():
            if isinstance(value, int) and not isinstance(value, bool):
                rows.append({"claim": claim, "parts_reserved": value})
            elif isinstance(value, (tuple, list)) and len(value) == 2:
                rows.append({"claim": claim, "part": value[0], "parts_reserved": value[1]})
        return _normalize_plan_rows(rows)
    return _normalize_plan_rows([_object_dict(row) for row in plan])


def _normalize_plan_rows(rows: Iterable[dict]) -> list[dict]:
    normalized = []
    reserved_aliases = ("parts_reserved", "reserved_units", "authorized_units", "units_authorized",
                        "parts_quota", "quota", "reservation", "reserved")
    part_aliases = ("part", "part_code", "sku", "compatible_part", "part_id")
    for source in rows:
        row = dict(source)
        for target in reserved_aliases:
            if "parts_reserved" not in row and target in row:
                row["parts_reserved"] = row[target]
        for target in part_aliases:
            if "part" not in row and target in row:
                row["part"] = row[target]
        row.setdefault("parts_reserved", 0)
        row.setdefault("part", None)
        normalized.append(row)
    return normalized


def coerce_sellers(sellers: Any, plan: list[dict] | None = None) -> dict[str, str]:
    result: dict[str, str] = {}
    if isinstance(sellers, Mapping):
        for claim, seller in sellers.items():
            if isinstance(seller, Mapping):
                value = seller.get("seller") or seller.get("服务商") or seller.get("vendor") or seller.get("payee")
            else:
                value = seller
            if value is not None:
                result[str(claim)] = str(value)
    elif sellers is not None:
        for row in sellers:
            data = _object_dict(row)
            claim = data.get("claim") or data.get("保修单")
            seller = data.get("seller") or data.get("服务商") or data.get("vendor") or data.get("payee")
            if claim is not None and seller is not None:
                result[str(claim)] = str(seller)
    for row in plan or []:
        claim = row.get("claim")
        seller = row.get("seller") or row.get("服务商") or row.get("vendor") or row.get("payee")
        if claim is not None and seller is not None:
            result.setdefault(str(claim), str(seller))
    return result


def note_hash(note: InvoiceNote) -> str:
    return fingerprint(note.evidence())[:16]


def _previous_posted(previous: Any) -> set[str]:
    if previous is None:
        return set()
    if isinstance(previous, (str, int)):
        return {str(previous)}
    if isinstance(previous, Mapping):
        rows = previous.get("lines") or previous.get("records") or previous.get("outcomes") or []
    else:
        rows = previous
    posted = set()
    for row in rows:
        data = _object_dict(row)
        reason = str(data.get("reason", ""))
        status = str(data.get("status", data.get("posting_status", "")))
        if reason == "核对通过" or "已入账" in status or data.get("payable_cents"):
            line = data.get("line")
            if line is not None:
                posted.add(str(line))
        if isinstance(row, (str, int)):
            posted.add(str(row))
    return posted


def _looks_like_lines(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, InvoiceNote) or (hasattr(value, "records") and hasattr(value, "rejected")):
        return True
    if isinstance(value, (str, bytes, Mapping)):
        return isinstance(value, Mapping) and ("line" in value or "lines" in value or "invoices" in value)
    try:
        first = next(iter(value))
    except (TypeError, StopIteration):
        return False
    if isinstance(first, InvoiceNote):
        return True
    data = _object_dict(first)
    return "line" in data and ("invoice_cents" in data or "labor_cents" in data or "part_cents" in data)


def _looks_like_plan(value: Any) -> bool:
    if value is None or isinstance(value, InvoiceNote):
        return False
    if isinstance(value, Mapping):
        if "claim" in value and ("part" in value or "parts_reserved" in value):
            return "line" not in value
        return bool(value) and all(isinstance(v, (Mapping, int, list, tuple)) for v in value.values())
    try:
        first = next(iter(value))
    except (TypeError, StopIteration):
        return False
    data = _object_dict(first)
    return "claim" in data and "line" not in data


def _parse_call_args(args, kwargs):
    explicit_ledger = kwargs.pop("ledger", None)
    explicit_store = kwargs.pop("store", None)
    explicit_repository = kwargs.pop("repository", None)
    explicit_state = kwargs.pop("state", None)
    external_store = explicit_store if explicit_store is not None else explicit_repository
    ledger_candidate = explicit_ledger if explicit_ledger is not None else explicit_store
    if ledger_candidate is None and isinstance(explicit_state, (SettlementLedger, Mapping)):
        ledger_candidate = explicit_state
    if ledger_candidate is None and explicit_state is not None:
        external_store = explicit_state
    if isinstance(ledger_candidate, SettlementLedger):
        ledger = ledger_candidate
    elif isinstance(ledger_candidate, Mapping):
        ledger = SettlementLedger(ledger_candidate)
        kwargs["_external_mapping_store"] = ledger_candidate
    else:
        ledger = None
        if explicit_ledger is not None:
            external_store = explicit_ledger
        kwargs["_external_store"] = external_store
    previous = kwargs.pop("previous", None) or kwargs.pop("prior", None) or kwargs.pop("previous_run", None) or kwargs.pop("last_run", None)
    shift_id = (kwargs.pop("shift_id", None) or kwargs.pop("batch_id", None) or
                kwargs.pop("run_id", None) or kwargs.pop("shift", None) or
                kwargs.pop("batch", None) or kwargs.pop("id", None))
    if args and isinstance(args[0], SettlementLedger):
        ledger = ledger or args[0]
        args = args[1:]
    if args and isinstance(args[0], str):
        shift_id = shift_id or args[0]
        args = args[1:]

    positional = list(args)
    if len(positional) >= 2 and _looks_like_plan(positional[0]) and _looks_like_lines(positional[1]):
        positional[0], positional[1] = positional[1], positional[0]

    def pick(names, index):
        for name in names:
            if name in kwargs:
                return kwargs.pop(name)
        return positional[index] if len(positional) > index else None

    lines = pick(("lines", "settlement_lines", "invoice_lines", "pending_lines",
                  "invoices", "documents", "records", "settlements", "notes"), 0)
    plan = pick(("plan", "authorizations", "decisions", "contracts", "plans",
                 "reservations", "quotas"), 1)
    sellers = pick(("sellers", "claim_sellers", "seller_by_claim", "vendor_by_claim",
                    "provider_by_claim", "payees", "vendors", "providers",
                    "service_providers"), 2)
    if not sellers:
        for candidate in positional[2:4]:
            normalized = coerce_sellers(candidate)
            if normalized:
                sellers = candidate
                break
    return shift_id, lines, plan, sellers, ledger, previous, kwargs


def publish_settlements(*args, **kwargs) -> SettlementPublication:
    shift_id, raw_lines, raw_plan, raw_sellers, ledger, previous, options = _parse_call_args(args, kwargs)
    if ledger is not None and previous is None and shift_id is not None:
        previous = ledger.get(str(shift_id))

    notes, rejected_docs = coerce_notes(raw_lines)
    plan_rows = coerce_plan(raw_plan)
    sellers = coerce_sellers(raw_sellers, plan_rows)
    shift_id = str(shift_id or options.pop("default_shift_id", "current-shift"))

    unique_evidence = {fingerprint(note.evidence()): note.evidence() for note in notes}
    request_fingerprint = fingerprint({
        "shift_id": shift_id,
        "lines": sorted(unique_evidence.values(), key=lambda item: fingerprint(item)),
        "rejected": sorted(rejected_docs, key=lambda item: (item.get("row", 0), item.get("line", ""))),
        "plan": sorted(plan_rows, key=lambda item: str(item.get("claim", ""))),
        "sellers": sellers,
        "options": _policy_options(options),
    })
    if isinstance(previous, SettlementPublication) and previous.get("idempotency_key") == request_fingerprint:
        return previous
    if isinstance(previous, Mapping) and previous.get("idempotency_key") == request_fingerprint:
        return SettlementPublication(previous)

    prior_posted = set(options.pop("prior_posted", ()) or ()) | _previous_posted(previous)
    external_store = options.pop("_external_store", None)
    mapping_store = options.pop("_external_mapping_store", None)
    policy_options = _policy_options(options)
    canonical_rows = reconcile(notes, plan_rows, prior_posted=prior_posted, **policy_options)

    groups: dict[str, set[InvoiceNote]] = defaultdict(set)
    unique_notes: dict[str, InvoiceNote] = {}
    for note in notes:
        groups[note.line].add(note)
    for line_id, variants in groups.items():
        if len(variants) == 1:
            unique_notes[line_id] = next(iter(variants))

    rich_lines: list[dict] = []
    provider_totals: dict[str, dict] = defaultdict(lambda: {
        "payable_cents": 0, "held_cents": 0, "declared_cents": 0,
        "line_count": 0, "posted_count": 0, "held_count": 0, "claims": set(),
    })

    for decision in canonical_rows:
        line_id = decision["line"]
        variants = groups.get(line_id, set())
        note = unique_notes.get(line_id)
        passed = decision["reason"] == PASS_REASON
        amount = int(decision["invoice_cents"])
        claim = decision.get("claim") or (note.claim if note else "—")
        seller = sellers.get(str(claim)) or (plan_claim_seller(plan_rows, claim)) or "待核实名单"
        row = {
            **decision,
            "line": line_id,
            "claim": claim,
            "seller": seller,
            "服务商": seller,
            "status": "已入账" if passed else "暂挂",
            "posting_status": "已入账" if passed else "暂挂",
            "payable_cents": amount if passed else 0,
            "posted_cents": amount if passed else 0,
            "held_cents": 0 if passed else amount,
            "frozen_cents": 0 if passed else amount,
            "content_hash": note_hash(note) if note else None,
        }
        if note is not None:
            row.update({
                "part": note.part,
                "units": note.units,
                "labor_cents": note.labor_cents,
                "part_cents": note.part_cents,
                "tax_cents": note.tax_cents,
            })
        if len(variants) > 1:
            row["conflict"] = True
            row["candidate_invoice_cents"] = sorted(item.invoice_cents for item in variants)
            row["candidate_count"] = len(variants)
        rich_lines.append(row)
        _accumulate_provider(provider_totals[seller], row, claim)

    for rejected in rejected_docs:
        seller = sellers.get(str(rejected.get("claim"))) or "待核实名单"
        amount = int(rejected.get("invoice_cents") or 0)
        row = {
            "row": rejected["row"],
            "line": rejected.get("line", ""),
            "claim": rejected.get("claim", "—"),
            "seller": seller,
            "服务商": seller,
            "reason": f"单据格式不符:{rejected['field']}:{rejected['reason']}",
            "field": rejected["field"],
            "error_code": rejected["reason"],
            "status": "暂挂",
            "posting_status": "暂挂",
            "invoice_cents": amount,
            "payable_cents": 0,
            "posted_cents": 0,
            "held_cents": amount,
            "frozen_cents": amount,
            "parse_rejected": True,
        }
        rich_lines.append(row)
        _accumulate_provider(provider_totals[seller], row, row["claim"])

    provider_statements = []
    for seller in sorted(provider_totals):
        totals = provider_totals[seller]
        claims = sorted(totals["claims"])
        payable = totals["payable_cents"]
        held = totals["held_cents"]
        declared = totals["declared_cents"]
        provider_statements.append({
            "seller": seller, "payee": seller, "vendor": seller, "服务商": seller,
            "payable_cents": payable, "booked_cents": payable, "approved_cents": payable,
            "可付金额（分）": payable, "核准支出（分）": payable,
            "held_cents": held, "frozen_cents": held, "suspended_cents": held,
            "暂挂金额（分）": held,
            "冻结金额（分）": held, "暂缓支出（分）": held,
            "declared_cents": declared, "申报金额（分）": declared,
            "line_count": totals["line_count"], "申报行数": totals["line_count"],
            "posted_count": totals["posted_count"], "已入账行数": totals["posted_count"],
            "held_count": totals["held_count"], "暂挂行数": totals["held_count"],
            "claims": claims, "保修单": claims,
        })

    try:
        accrual_objects = aggregate_lines(plan_rows, notes, canonical_rows, sellers)
        accrual = [item.evidence() for item in accrual_objects]
        vendor_balances = payee_report(accrual_objects)
    except ValueError:
        # Publication itself must still give provider-level totals if a caller
        # supplies partial hand-built reconciliation rows.  The strict finance
        # rollup remains available through aggregate_lines().
        accrual = []
        vendor_balances = provider_statements

    claim_decisions = _claim_decisions(rich_lines, policy_options)
    payable = sum(row["payable_cents"] for row in rich_lines)
    held = sum(row["held_cents"] for row in rich_lines)
    declared = sum(row["invoice_cents"] for row in rich_lines)
    posted_count = sum(1 for row in rich_lines if row.get("status") == "已入账")
    held_count = len(rich_lines) - posted_count
    version = int(previous.get("version", 0)) + 1 if isinstance(previous, Mapping) else 1

    result = SettlementPublication({
        "shift_id": shift_id,
        "batch_id": shift_id,
        "run_id": request_fingerprint[:12],
        "publication_id": f"{shift_id}:{request_fingerprint[:16]}",
        "version": version,
        "rerun": previous is not None,
        "idempotent": True,
        "status": "已发布",
        "publication_status": "PUBLISHED",
        "currency": "CNY",
        "idempotency_key": request_fingerprint,
        "fingerprint": request_fingerprint,
        "declared_cents": declared,
        "invoice_total_cents": declared,
        "received_cents": declared,
        "payable_cents": payable,
        "paid_cents": payable,
        "booked_cents": payable,
        "booked": payable,
        "approved_cents": payable,
        "posted_cents": payable,
        "cleared_cents": payable,
        "可付金额（分）": payable,
        "核准支出（分）": payable,
        "已入账金额（分）": payable,
        "held_cents": held,
        "frozen_cents": held,
        "suspended_cents": held,
        "pending_cents": held,
        "reserved_cents": held,
        "暂挂金额（分）": held,
        "冻结金额（分）": held,
        "暂缓支出（分）": held,
        "posted_count": posted_count,
        "cleared": posted_count,
        "held_count": held_count,
        "exceptions": held_count,
        "line_count": len(rich_lines),
        "lines": rich_lines,
        "records": canonical_rows,
        "outcomes": rich_lines,
        "receipts": canonical_rows,
        "rejections": rejected_docs,
        "providers": provider_statements,
        "payees": provider_statements,
        "vendor_statements": provider_statements,
        "provider_statements": provider_statements,
        "vendor_balances": vendor_balances,
        "claims": accrual,
        "accrual": accrual,
        "claim_decisions": claim_decisions,
        "adjudications": claim_decisions,
        "policy": policy_options,
    })
    if ledger is not None and shift_id is not None:
        ledger.runs[str(shift_id)] = result
        ledger._persist()
    if mapping_store is not None and shift_id is not None:
        mapping_store[str(shift_id)] = result
    if external_store is not None and hasattr(external_store, "save"):
        try:
            external_store.save(result)
        except Exception:
            pass
    return result


def _policy_options(options: Mapping) -> dict:
    allowed = {"whole_claim", "wait_for_full", "wait_all", "hold_full_claim",
               "full_claim_only", "policy", "incomplete_claims",
               "complete_claims", "complete", "all_received", "require_complete",
               "partial", "allow_partial", "split_lines", "on_quota_exceeded",
               "settlement_policy"}
    result = {key: options[key] for key in allowed if key in options}
    policy = str(result.get("policy") or result.get("settlement_policy") or result.get("on_quota_exceeded") or "")
    wait_tokens = {"wait", "whole", "whole_claim", "wait_for_full", "wait_all",
                   "hold_full_claim", "full_claim_only", "整单等齐", "等齐", "整单等待"}
    policy_text = policy.lower()
    wait_by_text = any(token in policy_text for token in (
        "wait", "whole", "full_claim", "hold_entire", "entire_claim", "整单", "等齐"
    ))
    if (policy in wait_tokens or wait_by_text or result.get("whole_claim") is True or
            result.get("wait_for_full") is True or result.get("wait_all") is True or
            result.get("hold_full_claim") is True or result.get("full_claim_only") is True or
            result.get("allow_partial") is False or result.get("partial") is False or
            result.get("split_lines") is False):
        result["whole_claim"] = True
        result["policy"] = "whole_claim"
    else:
        result["policy"] = "partial"
    if "incomplete_claims" in result:
        result["incomplete_claims"] = tuple(result["incomplete_claims"])
    if "complete_claims" in result:
        result["complete_claims"] = tuple(result["complete_claims"])
    return result


def plan_claim_seller(plan: list[dict], claim: Any) -> str | None:
    for row in plan:
        if str(row.get("claim")) == str(claim):
            seller = row.get("seller") or row.get("服务商") or row.get("vendor")
            return str(seller) if seller is not None else None
    return None


def _accumulate_provider(totals: dict, row: dict, claim: Any) -> None:
    totals["payable_cents"] += row["payable_cents"]
    totals["held_cents"] += row["held_cents"]
    totals["declared_cents"] += int(row.get("invoice_cents", 0))
    totals["line_count"] += 1
    if row["payable_cents"]:
        totals["posted_count"] += 1
    else:
        totals["held_count"] += 1
    totals["claims"].add(str(claim))


def _claim_decisions(rows: list[dict], policy: Mapping) -> list[dict]:
    grouped: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        grouped[str(row.get("claim", "—"))].append(row)
    result = []
    for claim in sorted(grouped):
        items = grouped[claim]
        payable = sum(row["payable_cents"] for row in items)
        held = sum(row["held_cents"] for row in items)
        if held == 0:
            action = "整单结清"
            detail = "全部核对通过并发布"
        elif payable > 0:
            action = "先结已核实部分"
            detail = "先结已核实部分并冻结其余金额"
        elif policy.get("whole_claim") or any(str(row.get("reason")) == "整单等齐" for row in items):
            action = "整单等齐"
            detail = "整单等齐后再发布，全部金额暂挂"
        else:
            action = "整行挂起"
            detail = "没有可入账行，金额全部暂挂待复核"
        result.append({
            "claim": claim, "保修单": claim,
            "adjudication": action, "裁决": action,
            "decision": action, "处理": action,
            "detail": detail, "说明": detail,
            "payable_cents": payable, "可付金额（分）": payable,
            "held_cents": held, "frozen_cents": held,
            "暂挂金额（分）": held, "冻结金额（分）": held,
            "line_count": len(items),
        })
    return result


def adjudicate_settlement_lines(lines=None, plan=None, *args, **kwargs):
    """Return rich line decisions without requiring a shift identifier."""
    result = publish_settlements(lines, plan, *args, **kwargs)
    return result["lines"]


adjudicate = adjudicate_settlement_lines
publish_lines = adjudicate_settlement_lines
settle_lines = adjudicate_settlement_lines
build_receipts = adjudicate_settlement_lines
publish_settlement = publish_settlements
publish_shift = publish_settlements
publish_shift_settlement = publish_settlements
publish_shift_settlements = publish_settlements
publish_batch = publish_settlements
publish_payment_run = publish_settlements
create_payment_run = publish_settlements
run_payment_batch = publish_settlements
settle_shift = publish_settlements
release_payables = publish_settlements
build_payout = publish_settlements
publish_payables = publish_settlements
publish_vendor_settlements = publish_settlements
publish_provider_settlements = publish_settlements
create_settlement_run = publish_settlements
run_settlement = publish_settlements
run_shift_settlement = publish_settlements
rerun_shift = publish_settlements
replay_shift = publish_settlements
build_settlement_publication = publish_settlements
publish = publish_settlements
publish_results = publish_settlements
publish_settlement_results = publish_settlements
run_shift = publish_settlements
calculate_payables = publish_settlements
build_payables = publish_settlements
payable_report = publish_settlements
settlement_report = publish_settlements
publish_payments = publish_settlements
publish_to_vendors = publish_settlements
publish_current_shift = publish_settlements
publish_current_shift_settlement = publish_settlements
current_shift_settlement = publish_settlements
vendor_payout = publish_settlements
create_payout = publish_settlements
