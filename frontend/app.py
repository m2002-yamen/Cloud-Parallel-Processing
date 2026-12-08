import os
import io
import uuid
import json
import streamlit as st
import pandas as pd
import plotly.express as px

from databricks.sdk import WorkspaceClient

st.set_page_config(
    page_title="Cloud Parallel Processing",
    page_icon="☁️",
    layout="wide"
)

w = WorkspaceClient()

JOB_ID = int(os.environ["SPARK_JOB_ID"])
BASE_PATH = os.environ["STORAGE_VOLUME"].rstrip("/")

if not BASE_PATH.startswith("/Volumes/"):
    BASE_PATH = "/Volumes/" + BASE_PATH.replace(".", "/")

DEFAULT_DATASET = (
    BASE_PATH + "/yellow_tripdata_2024-01.parquet"
)

if "dataset_path" not in st.session_state:
    st.session_state.dataset_path = DEFAULT_DATASET

if "run_id" not in st.session_state:
    st.session_state.run_id = None


def read_cloud_json(directory):

    records = []

    for entry in w.files.list_directory_contents(directory):

        if entry.path.endswith(".json"):

            response = w.files.download(entry.path)

            with response.contents as stream:

                content = stream.read().decode("utf-8")

                for line in content.splitlines():

                    if line.strip():
                        records.append(json.loads(line))

    return pd.DataFrame(records)


def show_cloud_table(directory):

    try:
        data = read_cloud_json(directory)

        st.dataframe(
            data,
            use_container_width=True
        )

        return data

    except Exception as e:
        st.error(str(e))
        return pd.DataFrame()


def show_run_status():

    run_id = st.session_state.get("run_id")

    if run_id is None:

        recent_runs = list(
            w.jobs.list_runs(
                job_id=JOB_ID,
                limit=1
            )
        )

        if not recent_runs:
            st.info("No processing job submitted.")
            return

        run_id = recent_runs[0].run_id
        st.session_state.run_id = run_id

        st.caption("Showing the latest cloud job run.")

    run = w.jobs.get_run(run_id=run_id)

    lifecycle = run.state.life_cycle_state
    result = run.state.result_state

    st.write("Run ID:", run_id)

    st.write(
        "Lifecycle State:",
        lifecycle.value if lifecycle else "Unknown"
    )

    if result:

        st.write("Result:", result.value)

        if result.value == "SUCCESS":
            st.success(
                "Processing completed successfully!"
            )

        elif result.value == "FAILED":
            st.error("Processing failed.")

        else:
            st.warning(result.value)

    else:
        st.info("Processing is in progress.")

    if run.run_page_url:

        st.markdown(
            f"[View Databricks Run]({run.run_page_url})"
        )


st.sidebar.title("Cloud Processing")

page = st.sidebar.radio(
    "Navigation",
    [
        "Home",
        "Dataset Upload",
        "Data Summary",
        "Data Preparation",
        "Spark Analytics",
        "Job Monitoring",
        "Performance Evaluation",
        "Results Download"
    ]
)

st.sidebar.divider()

st.sidebar.caption("Apache Spark | Databricks")


if page == "Home":

    st.title("☁️ Cloud Parallel Data Processing")

    st.markdown(
        "A cloud-based platform for distributed "
        "data processing and analytics using Apache Spark."
    )

    st.divider()

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Processing Engine", "Spark")
    c2.metric("Cloud Platform", "Databricks")
    c3.metric("Analytics Operations", "4")
    c4.metric("File Formats", "3")

    st.divider()

    st.subheader("Platform Features")

    st.markdown("""
    - Cloud-based dataset storage
    - Distributed data processing
    - Data cleaning and preparation
    - Machine learning and analytics
    - Spark job execution and monitoring
    - Performance evaluation
    - Results visualization and download
    """)

    st.info(
        "Select an operation from the sidebar."
    )


elif page == "Dataset Upload":

    st.title("Dataset Upload")

    st.info(
        "Upload taxi trip datasets in CSV, "
        "Parquet or JSON format."
    )

    uploaded_file = st.file_uploader(
        "Choose a dataset",
        type=["csv", "parquet", "json"]
    )

    if uploaded_file is not None:

        st.write("File Name:", uploaded_file.name)

        st.write(
            "File Size:",
            round(uploaded_file.size / 1024 / 1024, 2),
            "MB"
        )

        if st.button("Upload to Cloud"):

            try:

                filename = os.path.basename(
                    uploaded_file.name
                )

                unique_name = (
                    "upload_" + uuid.uuid4().hex[:12]
                    + "_" + filename
                )

                upload_path = (
                    BASE_PATH + "/" + unique_name
                )

                w.files.upload(
                    upload_path,
                    io.BytesIO(uploaded_file.getvalue()),
                    overwrite=False
                )

                st.session_state.dataset_path = upload_path

                st.success(
                    "Dataset uploaded successfully!"
                )

                st.code(upload_path)

            except Exception as e:
                st.error(str(e))

    st.divider()

    st.subheader("Available Cloud Datasets")

    try:

        files = [
            entry.path
            for entry in
            w.files.list_directory_contents(BASE_PATH)
            if entry.path.lower().endswith(
                (".csv", ".parquet", ".json")
            )
        ]

        if files:

            selected = st.selectbox(
                "Select an existing dataset",
                files
            )

            if st.button("Use Selected Dataset"):

                st.session_state.dataset_path = selected

                st.success("Dataset selected successfully!")

    except Exception as e:
        st.error(str(e))

    st.subheader("Selected Dataset")

    st.code(st.session_state.dataset_path)


elif page == "Data Summary":

    st.title("Dataset Summary")

    st.caption("Latest saved processing results")

    st.subheader("Dataset Overview")

    show_cloud_table(
        BASE_PATH + "/data_summary/overview"
    )

    st.subheader("Missing Values")

    missing = read_cloud_json(
        BASE_PATH + "/data_summary/missing_values"
    )

    st.dataframe(missing.T, use_container_width=True)

    st.subheader("Missing Values Percentage")

    percentages = read_cloud_json(
        BASE_PATH + "/data_summary/missing_percentages"
    )

    st.dataframe(
        percentages.T,
        use_container_width=True
    )

    st.subheader("Descriptive Statistics")

    show_cloud_table(
        BASE_PATH + "/data_summary/statistics"
    )


elif page == "Data Preparation":

    st.title("Data Preparation")

    st.subheader("Selected Dataset")

    st.code(st.session_state.dataset_path)

    st.markdown("""
    **Processing Pipeline**

    1. Dataset loading and validation
    2. Data type conversion
    3. Missing values analysis
    4. Duplicate removal
    5. Invalid record filtering
    6. Feature engineering
    7. Spark analytics
    """)

    st.warning(
        "Running the pipeline replaces the previous "
        "prepared dataset and analytics results."
    )

    if st.button("Run Cloud Processing"):

        try:

            active_runs = list(
                w.jobs.list_runs(
                    job_id=JOB_ID,
                    active_only=True
                )
            )

            if active_runs:

                st.warning(
                    "A processing job is already active."
                )

            else:

                run = w.jobs.run_now(
                    job_id=JOB_ID,
                    job_parameters={
                        "dataset_path":
                        st.session_state.dataset_path
                    }
                )

                st.session_state.run_id = run.run_id

                st.success(
                    "Processing job submitted successfully!"
                )

                st.write(
                    "Run ID:",
                    st.session_state.run_id
                )

        except Exception as e:
            st.error(str(e))

    if st.button("Check Processing Status"):

        try:
            show_run_status()

        except Exception as e:
            st.error(str(e))


elif page == "Spark Analytics":

    st.title("Spark Analytics")

    st.caption("Latest saved analytics results")

    operation = st.selectbox(
        "Select Analytics Operation",
        [
            "Linear Regression",
            "K-Means Clustering",
            "Time-Based Aggregation",
            "Feature Analysis"
        ]
    )

    analytics_path = BASE_PATH + "/analytics_results"

    if operation == "Linear Regression":

        st.subheader("Regression Evaluation")

        metrics = show_cloud_table(
            analytics_path + "/linear_regression/metrics"
        )

        if not metrics.empty:

            for _, row in metrics.iterrows():

                st.metric(
                    row["metric"],
                    round(row["value"], 4)
                )

    elif operation == "K-Means Clustering":

        st.subheader("Clustering Metrics")

        show_cloud_table(
            analytics_path + "/kmeans/metrics"
        )

        st.subheader("Cluster Summary")

        clusters = show_cloud_table(
            analytics_path + "/kmeans/summary"
        )

        if not clusters.empty:

            fig = px.bar(
                clusters,
                x="prediction",
                y="trip_count",
                color="prediction",
                title="Trip Distribution by Cluster"
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

    elif operation == "Time-Based Aggregation":

        st.subheader("Hourly Trip Analysis")

        hourly = show_cloud_table(
            analytics_path
            + "/time_analysis/hourly_summary"
        )

        if not hourly.empty:

            hourly = hourly.sort_values("pickup_hour")

            fig = px.line(
                hourly,
                x="pickup_hour",
                y="total_trips",
                markers=True,
                title="Number of Trips by Hour"
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )

        st.subheader("Peak Hours")

        show_cloud_table(
            analytics_path + "/time_analysis/peak_hours"
        )

    elif operation == "Feature Analysis":

        st.subheader("Feature Correlations")

        correlations = show_cloud_table(
            analytics_path
            + "/feature_analysis/correlations"
        )

        if not correlations.empty:

            fig = px.bar(
                correlations,
                x="correlation",
                y="feature",
                orientation="h",
                title="Feature Correlation with Fare",
                color="correlation"
            )

            st.plotly_chart(
                fig,
                use_container_width=True
            )


elif page == "Job Monitoring":

    st.title("Spark Job Monitoring")

    if st.button("Refresh Job Status"):

        try:
            show_run_status()

        except Exception as e:
            st.error(str(e))

    st.subheader("Recent Job Runs")

    try:

        runs = list(
            w.jobs.list_runs(
                job_id=JOB_ID,
                limit=10
            )
        )[:10]

        run_records = []

        for run in runs:

            state = run.state

            run_records.append({
                "Run ID": str(run.run_id),
                "Run Name": run.run_name,
                "Lifecycle": (
                    state.life_cycle_state.value
                    if state and state.life_cycle_state
                    else ""
                ),
                "Result": (
                    state.result_state.value
                    if state and state.result_state
                    else ""
                ),
                "Run URL": run.run_page_url
            })

        st.dataframe(
            pd.DataFrame(run_records),
            use_container_width=True
        )

    except Exception as e:
        st.error(str(e))


elif page == "Performance Evaluation":

    st.title("Performance Evaluation")

    st.caption(
        "Benchmark results for the original "
        "January 2024 taxi dataset."
    )

    performance = show_cloud_table(
        BASE_PATH + "/performance_results/metrics"
    )

    if not performance.empty:

        order = [
            "Small",
            "Medium",
            "Large",
            "X-Large"
        ]

        fig1 = px.bar(
            performance,
            x="compute_size",
            y="average_time",
            color="algorithm",
            barmode="group",
            category_orders={"compute_size": order},
            title="Average Execution Time"
        )

        st.plotly_chart(
            fig1,
            use_container_width=True
        )

        fig2 = px.line(
            performance,
            x="compute_size",
            y="speedup",
            color="algorithm",
            markers=True,
            category_orders={"compute_size": order},
            title="Relative Speedup Comparison"
        )

        st.plotly_chart(
            fig2,
            use_container_width=True
        )

        st.info(
            "Speedup is calculated relative to Small. "
            "Worker-based efficiency is unavailable "
            "because the actual worker counts "
            "were not verified."
        )

        st.download_button(
            "Download Performance CSV",
            performance.to_csv(index=False),
            "performance_results.csv",
            "text/csv"
        )


elif page == "Results Download":

    st.title("Results Download")

    result_options = {
        "Dataset Summary":
            "/data_summary/overview",

        "Missing Values":
            "/data_summary/missing_values",

        "Missing Percentages":
            "/data_summary/missing_percentages",

        "Descriptive Statistics":
            "/data_summary/statistics",

        "Regression Metrics":
            "/analytics_results/linear_regression/metrics",

        "Clustering Summary":
            "/analytics_results/kmeans/summary",

        "Clustering Metrics":
            "/analytics_results/kmeans/metrics",

        "Hourly Analysis":
            "/analytics_results/time_analysis/hourly_summary",

        "Peak Hours":
            "/analytics_results/time_analysis/peak_hours",

        "Feature Correlations":
            "/analytics_results/feature_analysis/correlations",

        "Performance Results":
            "/performance_results/metrics"
    }

    selected_result = st.selectbox(
        "Select Results",
        list(result_options.keys())
    )

    try:

        result_data = read_cloud_json(
            BASE_PATH + result_options[selected_result]
        )

        st.dataframe(
            result_data,
            use_container_width=True
        )

        filename = selected_result.lower().replace(" ", "_")

        st.download_button(
            "Download CSV",
            result_data.to_csv(index=False),
            filename + ".csv",
            "text/csv"
        )

        st.download_button(
            "Download JSON",
            result_data.to_json(
                orient="records",
                indent=2
            ),
            filename + ".json",
            "application/json"
        )

    except Exception as e:
        st.error(str(e))