"""The workflow: models propose, code queries, computes and checks, a person passes each gate."""

import functools
import logging
import operator
import time
from dataclasses import dataclass
from typing import Annotated, Any, TypedDict

from langchain.agents import create_agent
from langchain.agents.structured_output import ToolStrategy
from langchain_core.language_models import BaseChatModel
from langgraph.errors import GraphRecursionError
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, Send, interrupt

from ai_platform.analytics import checks, citations, tracing, verdicts
from ai_platform.analytics.dashboard import build_spec, digest
from ai_platform.analytics.llm import ModelAnswerInvalid, ask, delimit, prompt
from ai_platform.analytics.loop import run as run_async
from ai_platform.analytics.models import (
    Context,
    DashboardDraft,
    Hypotheses,
    Insight,
    Plan,
    Scope,
    StepReading,
)
from ai_platform.analytics.plan import PROFILE_STEP, check_plan, metric_map, missing_roles, profile_step
from ai_platform.analytics.semantic import QueryRefused, SemanticLayer
from ai_platform.analytics.settings import Policy, load_policy
from ai_platform.analytics.skills import bodies, index, load_skills
from ai_platform.analytics.stats import last_complete_month, profile, statistics
from ai_platform.analytics.telemetry import STAGE_SECONDS, Usage

log = logging.getLogger("analytics")

SCOPE_TOOLS = ("list_metrics", "metric_lineage")
CAVEATS = {
    "time": "application_date is synthetic, so movements over time show how the pipeline works, not history",
    "default_rate": "default_rate covers only applications with a known outcome",
    "context": "the policy and definition passages could not be searched, so none inform this analysis",
}


def _merge(left: dict, right: dict) -> dict:
    return left | right


class State(TypedDict, total=False):
    analysis_id: str
    question: str
    clarifications: list[str]
    feedback: dict[str, list[str]]
    catalog: dict
    scope: dict
    passages: list[dict]
    context_error: bool
    hypotheses: list[dict]
    blocked: list[dict]
    plan: list[dict]
    results: Annotated[dict, _merge]
    attempts: dict[str, int]
    findings: list[dict]
    insight: dict
    spec: dict
    receipt: dict
    publish_error: str | None
    decisions: Annotated[list[dict], operator.add]
    status: str
    stop_reason: str


@dataclass
class Deps:
    model: BaseChatModel
    semantic: SemanticLayer
    publisher: Any
    policy: Policy


def stop(reason: str) -> Command:
    return Command(update={"status": "stopped", "stop_reason": reason[:2000]}, goto=END)


def _rejected(answer: dict) -> Command:
    return Command(update={"decisions": [answer], "status": "rejected"}, goto=END)


def _gate(state: State, name: str, content: dict) -> dict:
    """Wait for a person. The ref is the digest of exactly what they are shown."""
    shown = {"round": len(state.get("decisions", []))} | content
    ref = digest(shown)
    while True:
        answer = interrupt({"gate": name, "ref": ref, "content": shown})
        if answer["ref"] == ref:
            return {"gate": name} | answer


def _with_feedback(state: State, stage: str, answer: dict) -> dict:
    feedback = dict(state.get("feedback", {}))
    feedback[stage] = [*feedback.get(stage, []), answer["comment"] or ""]
    return {"decisions": [answer], "feedback": feedback}


def _comments(state: State, stage: str) -> str:
    comments = state.get("feedback", {}).get(stage)
    return delimit("analyst_comments", comments) if comments else ""


def _passages(state: dict) -> str:
    """Retrieved text for a prompt; runs from before the context step have none."""
    keys = ("id", "source_type", "title", "text")
    found = [{key: p[key] for key in keys} for p in state.get("passages", [])]
    return delimit("passages", found) if found else ""


def _used_passages(state: dict) -> list[dict]:
    texts = [step["purpose"] for step in state.get("plan", [])]
    for evidence in state.get("results", {}).values():
        texts += [verdict["note"] for verdict in evidence.get("verdicts", [])]
    if insight := state.get("insight"):
        texts += [insight["headline"], *(f["text"] for f in insight["findings"]), *insight["limitations"]]
    return citations.cited_passages(texts, state.get("passages", []))


def _cited(content: dict, state: State) -> dict:
    """Added only when something is cited, so the digest of an older run's gate does not change."""
    used = _used_passages(state)
    return content | {"passages": used} if used else content


def _tables(evidence: dict, policy: Policy) -> dict:
    keep = ("columns", "incomplete_periods", "suppressed_groups", "grain")
    return {key: evidence.get(key) for key in keep} | {
        "rows": evidence["rows"][: policy.model_rows],
        "rows_total": len(evidence["rows"]),
        "derived": evidence["derived"][: policy.model_rows],
    }


class Workflow:
    def __init__(self, deps: Deps) -> None:
        self.deps = deps
        self.policy = deps.policy
        self.skills = load_skills()

    def compile(self, checkpointer):
        graph = StateGraph(State)
        for name in (
            "scope",
            "clarify",
            "context",
            "hypothesize",
            "plan",
            "plan_gate",
            "validate",
            "insight",
            "insight_gate",
            "propose",
            "publish_gate",
            "publish",
        ):
            graph.add_node(name, self._timed(name, getattr(self, name)))
        graph.add_node("analyse", self._timed("analyse", self.analyse))
        graph.add_edge(START, "scope")
        graph.add_edge("analyse", "validate")
        return graph.compile(checkpointer=checkpointer)

    def config(self, analysis_id: str) -> dict:
        return {
            "configurable": {"thread_id": analysis_id},
            "max_concurrency": self.policy.parallelism,
            "recursion_limit": 200,
        }

    def _timed(self, name, node):
        @functools.wraps(node)
        def run(state: State):
            start = time.perf_counter()
            try:
                return node(state)
            except ModelAnswerInvalid as error:
                return stop(str(error))
            finally:
                if not name.endswith(("gate", "clarify")):
                    STAGE_SECONDS.labels(name).observe(time.perf_counter() - start)

        return run

    def _ask(self, role: str, schema, system: str, user: str):
        return ask(self.deps.model, role, schema, system, user, self.policy.output_retries)

    # scope

    async def _scope_agent(self, user: str) -> Scope:
        tools = await self.deps.semantic.tools()
        agent = create_agent(
            self.deps.model,
            tools=[tools[name].model_copy(update={"handle_tool_error": True}) for name in SCOPE_TOOLS],
            system_prompt=prompt("scope"),
            response_format=ToolStrategy(Scope, handle_errors=True),
            checkpointer=False,
        )
        for _ in range(self.policy.output_retries + 1):
            try:
                reply = await agent.ainvoke(
                    {"messages": [("user", user)]},
                    config={"recursion_limit": 12, "callbacks": [Usage("scope")]},
                )
            except GraphRecursionError:
                continue
            if reply.get("structured_response"):
                return reply["structured_response"]
        raise ModelAnswerInvalid("scope gave no valid Scope")

    def scope(self, state: State):
        catalog = self.deps.semantic.list_metrics()
        user = delimit("question", state["question"])
        if state.get("clarifications"):
            user += "\n" + delimit("analyst_answers", state["clarifications"])
        user += f"\nLast complete month in the data: {last_complete_month(catalog)}"
        # An empty context but for the trace: the agent is no subgraph of this run and saves no checkpoints.
        scope = tracing.detached().run(run_async, self._scope_agent(user)).model_dump()
        known = metric_map(catalog)
        scope["metrics"] = [name for name in scope["metrics"] if name in known]
        update = {"catalog": catalog, "scope": scope, "status": "running"}
        if scope["open_questions"]:
            if len(state.get("clarifications", [])) >= self.policy.clarify_rounds:
                return stop("the question is still ambiguous: " + "; ".join(scope["open_questions"]))
            return Command(update=update, goto="clarify")
        if not scope["metrics"]:
            return stop("no governed metric answers this question")
        return Command(update=update, goto="context")

    def context(self, state: State):
        """Definitions and caveats help the analysis; only the metrics are essential to it."""
        question = " ".join([state["question"], *state.get("clarifications", [])])[:500]
        limit = self.policy.context_passages
        try:
            found = Context.model_validate(self.deps.semantic.search_context(question, limit))
        except Exception:
            log.warning("no context for analysis %s", state["analysis_id"], exc_info=True)
            return Command(update={"passages": [], "context_error": True}, goto="hypothesize")
        passages = [p.model_dump() | {"id": f"C{n:02d}"} for n, p in enumerate(found.passages[:limit], 1)]
        return Command(update={"passages": passages, "context_error": False}, goto="hypothesize")

    def clarify(self, state: State):
        answer = _gate(state, "clarify", {"questions": state["scope"]["open_questions"]})
        if answer["decision"] == "reject":
            return _rejected(answer)
        clarifications = [*state.get("clarifications", []), answer["comment"] or ""]
        return Command(update={"decisions": [answer], "clarifications": clarifications}, goto="scope")

    # hypotheses and plan

    def hypothesize(self, state: State):
        metrics = metric_map(state["catalog"])
        system = prompt(
            "hypothesis",
            "Strategies:\n"
            + index(self.skills, [n for n in self.skills if self.skills[n].required_roles])
            + "\n\n"
            + bodies(self.skills, ["credit-domain"]),
        )
        user = "\n".join(
            [
                delimit("question", state["question"]),
                delimit("analyst_answers", state.get("clarifications", [])),
                delimit("scope", state["scope"]),
                delimit("metrics", [metrics[name] for name in state["scope"]["metrics"]]),
            ]
        )
        answer = self._ask("hypothesis", Hypotheses, system, user)
        usable, blocked = [], []
        for number, item in enumerate(answer.hypotheses[: self.policy.max_hypotheses], 1):
            hypothesis = item.model_dump() | {"id": f"H{number}"}
            metric = metrics.get(item.metric)
            missing = missing_roles(self.skills[item.strategy], metric) if metric else ["metric"]
            if missing:
                blocked.append(
                    {
                        "hypothesis": hypothesis["id"],
                        "statement": item.statement,
                        "strategy": item.strategy,
                        "missing": missing,
                    }
                )
            else:
                usable.append(hypothesis)
        if not usable:
            reasons = "; ".join(f"{b['strategy']} lacks {', '.join(b['missing'])}" for b in blocked)
            return stop(f"no hypothesis can be tested: {reasons or 'none was proposed'}")
        return Command(update={"hypotheses": usable, "blocked": blocked}, goto="plan")

    def plan(self, state: State):
        catalog, hypotheses = state["catalog"], state["hypotheses"]
        system = prompt(
            "planner", bodies(self.skills, [h["strategy"] for h in hypotheses] + ["credit-domain"])
        )
        user = "\n".join(
            [
                delimit("question", state["question"]),
                delimit("analyst_answers", state.get("clarifications", [])),
                delimit("catalog", catalog),
                delimit("hypotheses", hypotheses),
                _passages(state),
                f"Last complete month in the data: {last_complete_month(catalog)}",
                f"At most {self.policy.max_steps - 1} steps.",
                _comments(state, "plan"),
            ]
        )
        errors: list[str] = []
        for _ in range(self.policy.plan_repairs + 1):
            feedback = "\n" + delimit("refused_because", errors) if errors else ""
            answer = self._ask("planner", Plan, system, user + feedback)
            steps, errors = check_plan(answer, catalog, hypotheses, self.policy)
            errors += [
                error
                for step in steps
                if citations.PASSAGE.search(step["purpose"])
                for error in citations.check_text(step["purpose"], {}, state.get("passages"))
            ]
            if not errors:
                first = profile_step(catalog, state["scope"]["metrics"])
                return Command(update={"plan": [first, *steps]}, goto="plan_gate")
        return stop("the plan was refused: " + "; ".join(errors))

    def plan_gate(self, state: State):
        content = {"hypotheses": state["hypotheses"], "blocked": state["blocked"], "steps": state["plan"]}
        answer = _gate(state, "plan", _cited(content, state))
        if answer["decision"] == "reject":
            return _rejected(answer)
        if answer["decision"] == "edit":
            return Command(update=_with_feedback(state, "plan", answer), goto="plan")
        return Command(
            update={"decisions": [answer], "attempts": {}},
            goto=[self._send(state, step) for step in state["plan"]],
        )

    # analysis and validation

    def _send(self, state: State, step: dict) -> Send:
        keys = ("catalog", "hypotheses", "question")
        shared = {key: state[key] for key in keys} | {"passages": state.get("passages", [])}
        return Send("analyse", {"step": step} | shared)

    def analyse(self, task: dict):
        step, catalog = task["step"], task["catalog"]
        try:
            result = self.deps.semantic.query(step["query"])
        except QueryRefused as error:
            failed = {"error": str(error), "rows": [], "derived": [], "verdicts": [], "columns": []}
            return {"results": {step["id"]: failed}}
        evidence = statistics(step["query"], result, catalog, self.policy)
        if step["id"] == PROFILE_STEP:
            evidence["derived"] = profile(evidence, step["query"]["metrics"][0])
            return {"results": {step["id"]: evidence | {"verdicts": []}}}
        system = prompt("analyst", bodies(self.skills, [step["strategy"], "credit-domain"]))
        user = "\n".join(
            [
                delimit("question", task["question"]),
                delimit("step", step),
                delimit("hypotheses", [h for h in task["hypotheses"] if h["id"] in step["hypotheses"]]),
                delimit("data", {step["id"]: _tables(evidence, self.policy)}),
                _passages(task),
            ]
        )
        try:
            reading = self._ask("analyst", StepReading, system, user)
        except ModelAnswerInvalid:
            reading = StepReading(verdicts=[])
        tested = {h["id"]: h["metric"] for h in task["hypotheses"]}
        results = {step["id"]: evidence}
        evidence["verdicts"] = verdicts.judge(
            reading, step, results, tested, self.policy, task.get("passages")
        )
        return {"results": {step["id"]: evidence}}

    def validate(self, state: State):
        findings = []
        for step in state["plan"]:
            evidence = state["results"][step["id"]]
            try:
                findings += checks.validate_step(
                    step, evidence, state["catalog"], self.deps.semantic, self.policy
                )
            except QueryRefused as error:
                findings.append(checks.finding("critical", step["id"], f"reconciliation failed: {error}"))
        critical = [f for f in findings if f["severity"] == "critical"]
        if not critical:
            return Command(update={"findings": findings}, goto="insight")
        failed = {f["step"] for f in critical}
        attempts = dict(state.get("attempts", {}))
        for step_id in failed:
            attempts[step_id] = attempts.get(step_id, 0) + 1
        if any(attempts[step_id] > self.policy.step_reruns for step_id in failed):
            reason = "validation still fails: " + "; ".join(f["message"] for f in critical)
            return Command(
                update={"findings": findings, "status": "stopped", "stop_reason": reason[:2000]}, goto=END
            )
        return Command(
            update={"findings": findings, "attempts": attempts},
            goto=[self._send(state, step) for step in state["plan"] if step["id"] in failed],
        )

    # insight

    def _verdicts(self, state: State) -> tuple[list[dict], dict[str, str]]:
        items = [v for step in state["plan"] for v in state["results"][step["id"]]["verdicts"]]
        return items, verdicts.overall(state["hypotheses"], items, state["blocked"])

    def _limitations(self, state: State, stated: list[str]) -> list[str]:
        """What must be said, whether or not the model said it."""
        out = list(stated)
        required = [f["message"] for f in state["findings"] if f["severity"] == "major"]
        required += [
            f"{b['strategy']} is blocked for {b['hypothesis']}: it lacks {', '.join(b['missing'])}"
            for b in state["blocked"]
        ]
        queries = [step["query"] for step in state["plan"][1:]]
        if any(g.startswith("metric_time__") for q in queries for g in q["group_by"]) or any(
            q["start_date"] or q["end_date"] for q in queries
        ):
            required.append(CAVEATS["time"])
        if any("default_rate" in q["metrics"] for q in queries):
            required.append(CAVEATS["default_rate"])
        if state.get("context_error"):
            required.append(CAVEATS["context"])
        return out + [item for item in required if item not in out]

    def insight(self, state: State):
        items, by_hypothesis = self._verdicts(state)
        system = prompt("insight", bodies(self.skills, ["credit-domain"]))
        user = "\n".join(
            [
                delimit("question", state["question"]),
                delimit("hypotheses", state["hypotheses"]),
                delimit("verdicts", {"overall": by_hypothesis, "by_step": items}),
                delimit("data", {k: _tables(v, self.policy) for k, v in sorted(state["results"].items())}),
                delimit("validation", [f["message"] for f in state["findings"]]),
                delimit("blocked", state["blocked"]),
                _passages(state),
                _comments(state, "insight"),
            ]
        )
        errors: list[str] = []
        for _ in range(self.policy.insight_repairs + 1):
            feedback = "\n" + delimit("refused_because", errors) if errors else ""
            answer = self._ask("insight", Insight, system, user + feedback)
            texts = [answer.headline, *(f.text for f in answer.findings), *answer.limitations]
            errors = [
                error
                for text in texts
                for error in citations.check_text(text, state["results"], state.get("passages"))
            ]
            errors += [
                f"a passage cannot support a finding on {f.hypothesis}; cite a metric cell too"
                for f in answer.findings
                if f.hypothesis and citations.PASSAGE.search(f.text) and not citations.CITATION.search(f.text)
            ]
            unknown = {f.hypothesis for f in answer.findings if f.hypothesis} - set(by_hypothesis)
            errors += [f"unknown hypothesis {name}" for name in sorted(unknown)]
            if not errors:
                value = answer.model_dump()
                # The verdict is code's, not the writer's.
                for finding in value["findings"]:
                    finding["verdict"] = by_hypothesis.get(finding["hypothesis"])
                value["limitations"] = self._limitations(state, value["limitations"])
                value["verdicts"] = by_hypothesis
                return Command(update={"insight": value}, goto="insight_gate")
        return stop("the insight was refused: " + "; ".join(errors))

    def insight_gate(self, state: State):
        items, _ = self._verdicts(state)
        content = {"insight": state["insight"], "verdicts": items, "validation": state["findings"]}
        answer = _gate(state, "insight", _cited(content, state))
        if answer["decision"] == "reject":
            return _rejected(answer)
        if answer["decision"] == "edit":
            return Command(update=_with_feedback(state, "insight", answer), goto="insight")
        return Command(update={"decisions": [answer]}, goto="propose")

    # dashboard

    def propose(self, state: State):
        system = prompt("viz", bodies(self.skills, ["chart-choice"]))
        steps = [
            {
                "step": step["id"],
                "purpose": step["purpose"],
                "metrics": step["query"]["metrics"],
                "time": state["results"][step["id"]]["time_column"],
                "segments": state["results"][step["id"]]["segment_columns"],
                "rows": len(state["results"][step["id"]]["rows"]),
            }
            for step in state["plan"]
        ]
        user = "\n".join(
            [
                delimit("question", state["question"]),
                delimit("insight", state["insight"]),
                delimit("steps", steps),
                _comments(state, "publish"),
            ]
        )
        labels = {metric["name"]: metric["label"] for metric in state["catalog"]["metrics"]}
        error = None
        for _ in range(self.policy.output_retries + 1):
            feedback = "\n" + delimit("refused_because", str(error)) if error else ""
            draft = self._ask("viz", DashboardDraft, system, user + feedback)
            try:
                spec = build_spec(draft, state["plan"], state["results"], state["analysis_id"], labels)
            except ValueError as failure:
                error = failure
                continue
            return Command(update={"spec": spec}, goto="publish_gate")
        return stop(f"no dashboard could be proposed: {error}")

    def publish_gate(self, state: State):
        content = {"spec": state["spec"], "digest": digest(state["spec"])}
        if state.get("publish_error"):
            content["last_error"] = state["publish_error"]
        answer = _gate(state, "publish", _cited(content, state))
        if answer["decision"] == "reject":
            return _rejected(answer)
        if answer["decision"] == "edit":
            return Command(update=_with_feedback(state, "publish", answer), goto="propose")
        return Command(update={"decisions": [answer]}, goto="publish")

    def publish(self, state: State):
        approval, key = state["decisions"][-1], digest(state["spec"])
        assert approval["gate"] == "publish" and approval["decision"] == "approve"
        if (state.get("receipt") or {}).get("digest") != key:
            try:
                receipt = self.deps.publisher.publish(state["spec"])
            except Exception as error:
                # The analysis is done and approved: wait for another decision instead of losing it.
                log.exception("publishing analysis %s failed", state["analysis_id"])
                return Command(update={"publish_error": f"{type(error).__name__}: publishing failed"},
                               goto="publish_gate")  # fmt: skip
            receipt |= {"digest": key, "approved_by": approval["by"], "approved_at": approval["at"]}
        else:
            receipt = state["receipt"]
        return Command(update={"receipt": receipt, "publish_error": None, "status": "published"}, goto=END)


def build(model, semantic, publisher, checkpointer, policy: Policy | None = None):
    workflow = Workflow(Deps(model, semantic, publisher, policy or load_policy()))
    return workflow, workflow.compile(checkpointer)


def pending_gate(snapshot) -> dict | None:
    """The gate a stored run waits at, if any."""
    for task in snapshot.tasks:
        for item in task.interrupts:
            return item.value
    return None


def view(state: dict) -> dict:
    """What an analyst may see of a run."""
    results = {}
    for step in state.get("plan", []):
        evidence = state.get("results", {}).get(step["id"])
        if evidence:
            keep = ("sql", "ran_at", "rows", "derived", "suppressed_groups", "verdicts", "error")
            results[step["id"]] = {"query": step["query"], "purpose": step["purpose"]}
            results[step["id"]] |= {key: evidence[key] for key in keep if key in evidence}
    return {
        "results": results,
        "validation": state.get("findings", []),
        "insight": state.get("insight"),
        "passages": _used_passages(state),
        "dashboard_url": (state.get("receipt") or {}).get("url"),
    }
