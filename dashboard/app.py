
import streamlit as st
import pandas as pd
import plotly.express as px

q4 = pd.read_csv("dashboard/data/q4.csv")
q5 = pd.read_csv("dashboard/data/q5.csv")

st.title("Women in Drug Research and Safety")
st.write("FAERS adverse event reports")

sex = st.sidebar.multiselect("Sex", ["Female", "Male"], default=["Female", "Male"])

# Q4
st.header("1. Which reactions are reported most often in women compared to men?")

reactions = pd.melt(q4, id_vars="meddra_pt", value_vars=["pct_of_female_reports", "pct_of_male_reports"], var_name="sex", value_name="percentage")
reactions["sex"] = reactions["sex"].replace({"pct_of_female_reports": "Female", "pct_of_male_reports": "Male"})
reactions = reactions[reactions["sex"].isin(sex)]

fig1 = px.bar(reactions, x="percentage", y="meddra_pt", color="sex", barmode="group", orientation="h", title = "Most often reported reactions by sex",
              labels={"percentage": "Percentage", "meddra_pt": "Reaction", "sex": "Sex"})

fig1.update_layout(height=850)
fig1.update_yaxes(tickmode="linear", dtick=1)
st.plotly_chart(fig1, use_container_width=True)

# Q5
st.header("2. Do women report serious outcomes more often than men, by age group?")

serious = q5[q5["sex"].isin(sex)]

fig2 = px.bar(serious, x="age_band", y="pct_serious", color="sex", barmode="group", 
              title="Reported serious outcomes by age group", 
              labels={"age_band": "Age group", "pct_serious": "Serious reports (%)", "sex": "Sex"})


st.plotly_chart(fig2, use_container_width=True)

# Validation
st.header("Validation")

st.write(q5[(q5["age_band"] == "18-44") & (q5["sex"] == "Female")][["reports", "pct_serious"]])

st.write("Q4 filter:", reactions["sex"].isin(sex).all())
st.write("Q5 filter:", serious["sex"].isin(sex).all())