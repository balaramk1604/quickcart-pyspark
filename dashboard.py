"""QuickCart dashboard. Run the pipeline first (python run_demo.py).

  streamlit run dashboard.py   -> web dashboard
  python dashboard.py          -> writes QuickCart_Report.xlsx
"""
import io
from pathlib import Path

import pandas as pd
from openpyxl.chart import BarChart, DoughnutChart, LineChart, Reference
from openpyxl.chart.label import DataLabelList
from openpyxl.styles import Alignment, Font, PatternFill

ROOT = Path(__file__).resolve().parent
REPORTS = ROOT / "output" / "reports"

# Excel sheet name -> CSV path inside a batch folder
SHEETS = {
    "Monthly Sales": "business/monthly_sales.csv",
    "Daily Sales": "business/daily_sales.csv",
    "Category Channel": "business/category_channel_sales.csv",
    "Top Products": "business/top_products_by_category.csv",
    "Top Customers": "business/top_customers_by_city.csv",
    "Customer Summary": "business/customer_summary.csv",
    "Payment Status": "business/payment_status_summary.csv",
    "Delivery Summary": "business/delivery_summary.csv",
    "Unmatched Payments": "business/unmatched_payments.csv",
    "Data Quality": "data_quality_report.csv",
    "Quality Rules": "quality_issue_summary.csv",
    "Reconciliation": "reconciliation_by_dataset.csv",
    "Checks": "reconciliation_checks.csv",
}


def load(batch):
    return {name: pd.read_csv(REPORTS / batch / path) for name, path in SHEETS.items()}


def add_dashboard(book, data):
    """First sheet: KPI cards and six native Excel charts, fed by a 'Chart Data' sheet."""
    ws = book.create_sheet("Dashboard", 0)
    src = book.create_sheet("Chart Data")
    ws.sheet_view.showGridLines = False
    ws.sheet_view.zoomScale = 80
    ws.page_setup.orientation = "landscape"             # prints / exports on one page
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    for i in range(1, 25):
        ws.column_dimensions[chr(64 + i)].width = 10.7

    def band(cells, text, size, fill, color="FFFFFF"):
        ws.merge_cells(cells)
        cell = ws[cells.split(":")[0]]
        cell.value = text
        cell.font = Font(bold=True, size=size, color=color)
        cell.fill = PatternFill("solid", fgColor=fill)
        cell.alignment = Alignment(horizontal="center", vertical="center")

    monthly, checks = data["Monthly Sales"], data["Checks"]
    # quality issues are summed over every batch, so this chart is never empty
    rejected = pd.concat(pd.read_csv(p) for p in sorted(REPORTS.glob("batch_*/data_quality_report.csv")))
    rejected = rejected.groupby("issue", as_index=False)["rows"].sum().sort_values("rows")

    band("A1:X2", "QuickCart Sales Dashboard", 22, "1F4E78")
    cards = [("Net sales", f"{monthly.net_sales.sum():,.2f}"),
             ("Orders", f"{monthly.orders.sum():,}"),
             ("Units sold", f"{monthly.units.sum():,}"),
             ("Quality issues (all batches)", f"{rejected['rows'].sum():,}"),
             ("Checks passed", f"{(checks.result == 'PASS').sum()}/{len(checks)}")]
    for (label, value), cols in zip(cards, ("A:E", "F:J", "K:O", "P:T", "U:X")):
        first, last = cols.split(":")
        band(f"{first}4:{last}4", label, 11, "D9E2F3", "1F4E78")
        band(f"{first}5:{last}6", value, 20, "D9E2F3", "1F4E78")

    def table(column, frame):
        """Write a two-column table to 'Chart Data' and return (values, labels)."""
        src.cell(1, column, frame.columns[0])
        src.cell(1, column + 1, frame.columns[1])
        for r, (label, value) in enumerate(frame.itertuples(index=False), start=2):
            src.cell(r, column, label)
            src.cell(r, column + 1, value)
        last = len(frame) + 1
        return (Reference(src, min_col=column + 1, min_row=1, max_row=last),
                Reference(src, min_col=column, min_row=2, max_row=last))

    cc = data["Category Channel"]
    charts = [
        ("Monthly net sales", LineChart(), monthly[["order_month", "net_sales"]], "A8"),
        ("Net sales by category", BarChart(),
         cc.groupby("category", as_index=False)["net_sales"].sum().sort_values("net_sales", ascending=False), "M8"),
        ("Net sales by channel", DoughnutChart(),
         cc.groupby("channel", as_index=False)["net_sales"].sum(), "A25"),
        ("Orders by payment status", BarChart(), data["Payment Status"][["payment_status", "orders"]], "M25"),
        ("Orders by delivery status", BarChart(),
         data["Delivery Summary"].groupby("delivery_status", as_index=False)["orders"].sum(), "A42"),
        ("Quality issues by type", BarChart(), rejected[["issue", "rows"]], "M42"),
    ]
    for n, (title, chart, frame, anchor) in enumerate(charts):
        values, labels = table(1 + n * 3, frame)
        chart.add_data(values, titles_from_data=True)
        chart.set_categories(labels)
        chart.title, chart.width, chart.height = title, 23, 8
        chart.title.overlay = False
        if isinstance(chart, DoughnutChart):
            chart.holeSize = 50
            chart.dataLabels = DataLabelList()
            chart.dataLabels.showPercent = True
            for name in ("showVal", "showSerName", "showCatName", "showLegendKey"):
                setattr(chart.dataLabels, name, False)
        else:
            chart.legend = None
            chart.varyColors = False
            chart.x_axis.delete = chart.y_axis.delete = False
            chart.y_axis.number_format = '#,##0,,"M"' if "sales" in title else "#,##0"
            if isinstance(chart, LineChart):
                chart.series[0].smooth = False
        if title == "Quality issues by type":
            chart.type, chart.height = "bar", 10      # horizontal, so long issue names fit
        ws.add_chart(chart, anchor)


def to_excel(data):
    """Dashboard sheet first, then every table as a formatted sheet."""
    buffer = io.BytesIO()
    with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
        for name, df in data.items():
            df.to_excel(writer, sheet_name=name, index=False)
            ws = writer.sheets[name]
            ws.freeze_panes = "A2"
            ws.auto_filter.ref = ws.dimensions
            for cell in ws[1]:
                cell.font = Font(bold=True, color="FFFFFF")
                cell.fill = PatternFill("solid", fgColor="1F4E78")
                ws.column_dimensions[cell.column_letter].width = max(16, len(str(cell.value)) + 4)
        add_dashboard(writer.book, data)
        writer.book.active = 0
        for ws in writer.book.worksheets[1:]:
            ws.sheet_view.tabSelected = False
    return buffer.getvalue()


def dashboard():
    import streamlit as st

    st.set_page_config(page_title="QuickCart Analytics", layout="wide")
    st.title("QuickCart Analytics Dashboard")
    batches = sorted(p.name for p in REPORTS.glob("batch_*"))
    if not batches:
        st.error("No reports found. Run: python run_demo.py")
        return
    batch = st.sidebar.selectbox("Batch (totals are cumulative)", batches, index=len(batches) - 1)
    data = load(batch)
    st.sidebar.download_button("Download Excel report", to_excel(data), f"QuickCart_{batch}.xlsx")

    monthly, recon, checks = data["Monthly Sales"], data["Reconciliation"], data["Checks"]
    k1, k2, k3, k4 = st.columns([2, 1, 1.4, 1])
    k1.metric("Net sales", f"{monthly.net_sales.sum():,.2f}")
    k2.metric("Orders", f"{monthly.orders.sum():,}")
    k3.metric("Rows rejected (this batch)", f"{recon.rejected.sum():,}")
    k4.metric("Checks passed", f"{(checks.result == 'PASS').sum()}/{len(checks)}")

    sales, products, ops, quality, proof = st.tabs(
        ["Sales", "Products & Customers", "Payments & Delivery", "Data Quality", "Reconciliation"])

    with sales:
        st.subheader("Monthly net sales")
        st.line_chart(monthly, x="order_month", y="net_sales")
        st.subheader("Daily net sales")
        st.line_chart(data["Daily Sales"], x="order_date", y="net_sales")
        cc = data["Category Channel"]
        st.subheader("Revenue by category and channel")
        st.bar_chart(cc, x="category", y="net_sales", color="channel")

    with products:
        top = data["Top Products"]
        category = st.selectbox("Category", sorted(top.category.unique()))
        st.dataframe(top[top.category == category], hide_index=True, width="stretch")
        cust = data["Top Customers"]
        city = st.selectbox("City", sorted(cust.customer_city.dropna().unique()))
        st.dataframe(cust[cust.customer_city == city], hide_index=True, width="stretch")
        st.subheader("Customer order count, spend and latest order")
        st.dataframe(data["Customer Summary"], hide_index=True, width="stretch")

    with ops:
        st.subheader("Orders by payment status")
        st.bar_chart(data["Payment Status"], x="payment_status", y="orders")
        st.dataframe(data["Payment Status"], hide_index=True, width="stretch")
        st.subheader("Delivery status and duration (days)")
        st.dataframe(data["Delivery Summary"], hide_index=True, width="stretch")
        st.subheader("Unmatched payments")
        st.dataframe(data["Unmatched Payments"], hide_index=True, width="stretch")

    with quality:
        st.subheader("Rejected rows by issue")
        dq = data["Data Quality"]
        if dq.empty:
            st.success("No rows rejected in this batch.")
        else:
            st.bar_chart(dq, x="issue", y="rows", color="dataset", horizontal=True)
            st.dataframe(dq, hide_index=True, width="stretch")
        st.subheader("Cross-record rules (A6)")
        st.dataframe(data["Quality Rules"], hide_index=True, width="stretch")

    with proof:
        st.subheader("Row counts")
        st.dataframe(recon, hide_index=True, width="stretch")
        st.subheader("Validation checks")
        st.dataframe(checks, hide_index=True, width="stretch")
        st.subheader("Rerun proof (A2)")
        st.dataframe(pd.read_csv(REPORTS / "idempotency_evidence.csv"), hide_index=True, width="stretch")


if __name__ == "__main__":
    from streamlit.runtime import exists

    if exists():
        dashboard()
    else:
        batch = sorted(p.name for p in REPORTS.glob("batch_*"))[-1]
        (ROOT / "QuickCart_Report.xlsx").write_bytes(to_excel(load(batch)))
        print(f"Wrote QuickCart_Report.xlsx ({batch})")
