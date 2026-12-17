"""Fraud Case Console: Streamlit app for Cloudera AI (reads/writes healthcare Iceberg tables over CDE Spark Connect)."""
import os
import sys

import pandas as pd
import streamlit as st

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # cai/
import bootstrap  # noqa: E402
import ask_data  # noqa: E402
import fraud_data as fd  # noqa: E402
import mistral_agent  # noqa: E402
from agent import FraudAgent  # noqa: E402

st.set_page_config(page_title="Fraud Case Console", page_icon="🩺", layout="wide")
REVIEWER = os.environ.get("GIT_AUTHOR_NAME") or os.environ.get("HADOOP_USER_NAME") or os.environ.get("USER", "investigator")
RISK_COLORS = {"HIGH": "🔴", "MEDIUM": "🟠", "LOW": "🟢"}


@st.cache_resource(show_spinner="Connecting to CDE Spark Connect…")
def spark():
    return bootstrap.get_spark()


def run(fn, *a, **kw):
    """Call a data function; reconnect once if the Spark Connect session was recycled."""
    try:
        return fn(spark(), *a, **kw)
    except Exception as e:  # noqa: BLE001
        if any(w in str(e).lower() for w in ("session", "unavailable", "closed", "not found", "expired")):
            spark.clear()
            return fn(spark(), *a, **kw)
        raise


@st.cache_data(ttl=120, show_spinner=False)
def cached(name, *args):
    return run(getattr(fd, name), *args)


def refresh():
    st.cache_data.clear()


# ---------------------------------------------------------------------- header + KPIs
st.title("🩺 Fraud Case Console")
st.caption("Healthcare claims flagged by the CDE fraud pipeline, explained by the LLM analysis job, "
           "and worked by investigators. Data: `healthcare.*` Iceberg tables via CDE Spark Connect.")
with st.sidebar:
    st.subheader("Session")
    st.write(f"Reviewer: **{REVIEWER}**")
    st.write(f"Spark session: `{bootstrap.SESSION}`")
    if st.button("🔄 Refresh data", width="stretch"):
        refresh()
        st.rerun()

k = cached("kpis")
c = st.columns(6)
c[0].metric("Flagged cases", f"{k['cases']:,}")
c[1].metric("Flagged amount", f"${k['amount']:,.0f}")
c[2].metric("Avg amount", f"${k['avg_amount']:,.0f}")
c[3].metric("High risk", f"{k['high_risk']:,}")
c[4].metric("Reviewed", f"{k['reviewed']:,}", f"{k['reviewed'] / max(k['cases'], 1):.1%} of cases", delta_color="off")
c[5].metric("Actioned amount", f"${k['amount_actioned']:,.0f}", f"{k['confirmed'] + k['referred']} claims", delta_color="off")

tab_over, tab_queue, tab_claim, tab_ask, tab_agent, tab_log = st.tabs(
    ["📊 Overview", "📋 Case queue", "🔎 Claim detail", "💬 Ask the data", "🤖 Investigator agent", "🗂️ Review log"])

# ---------------------------------------------------------------------- overview
with tab_over:
    a, b = st.columns(2)
    with a:
        st.markdown("**Cases by fraud type**")
        st.bar_chart(cached("breakdown", "fraud_type").set_index("fraud_type")["cases"], horizontal=True)
        st.markdown("**Cases by risk level (LLM analysis)**")
        st.bar_chart(cached("breakdown", "risk_level").set_index("risk_level")["cases"], horizontal=True)
    with b:
        st.markdown("**Cases by month**")
        m = cached("breakdown", "claim_month")
        m["claim_month"] = pd.to_datetime(m["claim_month"])
        st.line_chart(m.set_index("claim_month")["cases"])
        st.markdown("**Review status**")
        st.bar_chart(cached("breakdown", "review_status").set_index("review_status")["cases"], horizontal=True)
    a, b = st.columns(2)
    with a:
        st.markdown("**Cases by specialty**")
        st.bar_chart(cached("breakdown", "specialty").set_index("specialty")["cases"], horizontal=True)
    with b:
        st.markdown("**Top 10 providers by flagged cases**")
        st.dataframe(cached("breakdown", "provider_name", 10), hide_index=True, width="stretch")

# ---------------------------------------------------------------------- queue
with tab_queue:
    f = st.columns([1, 2, 1, 1.4])
    risk = f[0].multiselect("Risk", ["HIGH", "MEDIUM", "LOW"], default=["HIGH"])
    types = f[1].multiselect("Fraud type", ["Phantom Billing", "Duplicate Claims", "Upcoding", "Unnecessary Procedures"])
    status = f[2].multiselect("Review status", ["OPEN"] + fd.DECISIONS, default=["OPEN"])
    search = f[3].text_input("Search claim / provider / patient")
    q = cached("case_queue", tuple(risk), tuple(types), tuple(status), None, search or None, None, 300)
    st.write(f"{len(q):,} cases (max 300 shown, highest risk first). Select a row to open it.")
    q.insert(0, "", q["risk_level"].map(RISK_COLORS))
    sel = st.dataframe(q, hide_index=True, width="stretch", on_select="rerun", selection_mode="single-row",
                       column_config={"amount": st.column_config.NumberColumn(format="$%.0f"),
                                      "risk_score": st.column_config.ProgressColumn(min_value=0, max_value=1, format="%.2f")})
    if sel.selection.rows:
        st.session_state["claim_id"] = q.iloc[sel.selection.rows[0]]["claim_id"]
        st.info(f"Opened **{st.session_state['claim_id']}** in the Claim detail tab.")

# ---------------------------------------------------------------------- claim detail
with tab_claim:
    cid = st.text_input("Claim ID", value=st.session_state.get("claim_id", ""), placeholder="e.g. C05977").strip().upper()
    if cid:
        d = cached("claim_detail", cid)
        if not d.get("found"):
            st.warning(f"Claim {cid} not found.")
        elif not d.get("is_flagged"):
            st.success(f"Claim {cid} was not flagged by any fraud rule or label.")
        else:
            h = st.columns(4)
            h[0].metric("Risk", f"{RISK_COLORS.get(d['risk_level'], '')} {d['risk_level']}", f"score {d['risk_score']}", delta_color="off")
            h[1].metric("Fraud type", d["fraud_type"], d["detection_source"], delta_color="off")
            h[2].metric("Amount", f"${d['amount']:,.2f}")
            h[3].metric("Review status", d["review_status"])
            st.markdown(f"**LLM explanation** (confidence {d['confidence']})\n\n> {d['explanation']}")
            st.markdown(f"**Recommended action:** {d['recommended_action']}")
            l, r = st.columns(2)
            with l:
                st.markdown("**Claim & provider**")
                st.json({k: d.get(k) for k in ["claim_id", "claim_date", "patient_id", "patient_age", "insurance_provider",
                                               "provider_id", "provider_name", "specialty", "provider_state",
                                               "diagnosis_code", "procedure_code", "status"]}, expanded=True)
            with r:
                st.markdown("**Evidence given to the model**")
                st.json(d["evidence"], expanded=True)
            st.divider()
            st.markdown("**Investigator decision**")
            with st.form(f"review_{cid}", clear_on_submit=True):
                dec = st.radio("Decision", fd.DECISIONS, horizontal=True)
                notes = st.text_area("Notes", placeholder="What did you check? What happens next?")
                if st.form_submit_button("Save decision", type="primary"):
                    run(fd.record_review, cid, dec, notes, reviewer=REVIEWER, source="ui")
                    refresh()
                    st.success(f"Saved {dec} for {cid}.")
                    st.rerun()
            if d["review_history"]:
                st.markdown("**Review history**")
                st.dataframe(pd.DataFrame(d["review_history"]), hide_index=True, width="stretch")

# ---------------------------------------------------------------------- ask the data (text-to-SQL)
with tab_ask:
    if not ask_data.configured():
        st.info("Set SQL_LLM_URL, SQL_LLM_MODEL and SQL_LLM_API_KEY to enable text-to-SQL.")
    else:
        st.caption(f"Model: `{os.environ.get('SQL_LLM_MODEL')}` writes Spark SQL over the view `fraud_cases`; "
                   "only read-only SELECT queries are run.")
        examples = ["Total flagged amount per state, highest first",
                    "How many open HIGH risk cases does each specialty have?",
                    "Flagged claims per month for Upcoding in 2026",
                    "What share of all claims is flagged for each specialty?"]
        pick = st.selectbox("Example questions", [""] + examples)
        question = st.text_input("Question", value=pick, placeholder="Ask anything about the fraud cases…")
        if st.button("Ask", type="primary") and question:
            with st.spinner("Writing and running SQL…"):
                st.session_state["ask_result"] = run(ask_data.ask, question)
        r = st.session_state.get("ask_result")
        if r:
            st.code(r["sql"] or "", language="sql")
            st.caption(f"{r['latency_ms'] / 1000:.1f}s · {r['tokens']} tokens · attempt {r['attempts']}")
            if r["error"]:
                st.error(r["error"])
            else:
                df = r["df"]
                st.dataframe(df, hide_index=True, width="stretch")
                num = df.select_dtypes("number").columns
                if len(df.columns) == 2 and len(num) == 1 and 1 < len(df) <= 60:
                    st.bar_chart(df.set_index(df.columns[0])[num[0]])

# ---------------------------------------------------------------------- agent
with tab_agent:
    engines = (["Mistral Investigator · lakehouse connector"] if mistral_agent.configured() else []) + \
              ["Built-in agent · Spark tools"]
    engine = st.radio("Agent", engines, horizontal=True, label_visibility="collapsed")
    mistral_mode = engine.startswith("Mistral")
    key = "chat_mistral" if mistral_mode else "chat_builtin"
    st.session_state.setdefault(key, [])
    if mistral_mode:
        st.caption(f"**{mistral_agent.AGENT_NAME}** runs on the Mistral platform (`{mistral_agent.MODEL}`) and "
                   f"queries `harmonycatalog.healthcare` itself with read-only Trino SQL through the "
                   f"`{mistral_agent.CONNECTOR}` connector; the conversation is kept on the Mistral side. "
                   "Try: *which 3 providers look most suspicious versus their specialty peers?* · "
                   "*investigate the worst one and recommend next steps* · *what changed in the last month?*")
    else:
        if "agent" not in st.session_state:
            st.session_state.agent = FraudAgent(spark(), reviewer=REVIEWER)
        ag = st.session_state.agent
        st.caption(f"Brain: **{ag.mode}** (`{ag.model or 'simulated planner'}`), tools run on CDE Spark Connect and "
                   "can record decisions. Try: *compare PR089 and PR104* · *draft an SIU referral for C05977* · "
                   "*flagged amount per state* · *mark C05977 as confirmed fraud*")
    if st.button("New conversation", key=f"reset_{key}"):
        st.session_state[key], st.session_state["mistral_conv"] = [], None
        st.rerun()
    for msg in st.session_state[key]:
        with st.chat_message(msg["role"]):
            st.markdown(msg["content"], unsafe_allow_html=mistral_mode)
            if msg.get("trace"):
                with st.expander(f"🔧 {len(msg['trace'])} tool call(s)"
                                 + (f" · {msg['meta']}" if msg.get("meta") else "")):
                    for s in msg["trace"]:
                        sql = s["args"].get("sql") if isinstance(s.get("args"), dict) else None
                        st.markdown(f"`{s['tool']}`")
                        st.code(sql, language="sql") if sql else st.write(s["args"])
    if prompt := st.chat_input("Ask the investigator agent…"):
        st.session_state[key].append({"role": "user", "content": prompt})
        with st.spinner("Investigating…"):
            if mistral_mode:
                res = mistral_agent.ask(prompt, st.session_state.get("mistral_conv"))
                st.session_state["mistral_conv"] = res["conversation_id"]
                meta = f"{res['latency_ms'] / 1000:.0f}s · {res['usage'].get('total_tokens', 0):,} tokens"
            else:
                hist = [{"role": m["role"], "content": m["content"]} for m in st.session_state[key][:-1]]
                res, meta = ag.ask(prompt, hist), None
        st.session_state[key].append({"role": "assistant", "content": res["answer"], "trace": res["trace"], "meta": meta})
        if any(s["tool"] == "record_decision" for s in res["trace"]):
            refresh()
        st.rerun()

# ---------------------------------------------------------------------- review log
with tab_log:
    log = cached("recent_reviews", 200)
    st.write(f"{len(log)} most recent decisions (table `{fd.REVIEWS}`, append-only audit trail).")
    st.dataframe(log, hide_index=True, width="stretch")
