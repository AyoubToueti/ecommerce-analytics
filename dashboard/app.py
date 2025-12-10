import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import pandas as pd
import psycopg2
from datetime import datetime
import time

# Page config with auto-refresh
st.set_page_config(
    page_title="Real-time E-commerce Dashboard",
    page_icon="📊",
    layout="wide"
)

# Database connection function (no caching for real-time data)
def get_connection():
    return psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="analytics",
        user="spark",
        password="spark123"
    )

def load_metrics():
    try:
        conn = get_connection()
        df = pd.read_sql("""
            SELECT window_start, category, event_count, unique_users, active_sessions, adds_to_cart
            FROM real_time_metrics 
            WHERE window_start >= NOW() - INTERVAL '1 hour'
            ORDER BY window_start DESC 
            LIMIT 200
        """, conn)
        conn.close()
        
        if not df.empty:
            df['event_count'] = pd.to_numeric(df['event_count'], errors='coerce')
            df['unique_users'] = pd.to_numeric(df['unique_users'], errors='coerce')
            df['active_sessions'] = pd.to_numeric(df['active_sessions'], errors='coerce')
            df['window_start'] = pd.to_datetime(df['window_start'])
        
        return df
    except Exception as e:
        st.error(f"Database connection error: {e}")
        return pd.DataFrame()

def load_fraud_alerts():
    try:
        conn = get_connection()
        df = pd.read_sql("""
            SELECT detection_time, user_id, ip_address, events_in_window, unique_products_viewed
            FROM fraud_alerts 
            WHERE detection_time >= NOW() - INTERVAL '1 hour'
            ORDER BY detection_time DESC 
            LIMIT 50
        """, conn)
        conn.close()
        return df
    except Exception as e:
        return pd.DataFrame()

def load_sessions():
    try:
        conn = get_connection()
        df = pd.read_sql("""
            SELECT session_id, user_id, session_start, session_duration_seconds, device_type, events_count
            FROM user_sessions 
            WHERE session_start >= NOW() - INTERVAL '1 hour'
            ORDER BY session_start DESC 
            LIMIT 100
        """, conn)
        conn.close()
        return df
    except Exception as e:
        return pd.DataFrame()

def load_product_analytics():
    try:
        conn = get_connection()
        df = pd.read_sql("""
            SELECT window_start, category, product_name, view_count, unique_viewers, cart_adds, potential_revenue
            FROM product_analytics 
            WHERE window_start >= NOW() - INTERVAL '1 hour'
            ORDER BY view_count DESC 
            LIMIT 50
        """, conn)
        conn.close()
        return df
    except Exception as e:
        return pd.DataFrame()

# Title and auto-refresh indicator
col1, col2 = st.columns([4, 1])
with col1:
    st.title("📊 Real-time E-commerce Analytics Dashboard")
with col2:
    st.write(f"🔄 Last updated: {datetime.now().strftime('%H:%M:%S')}")

# Auto-refresh every 10 seconds
if 'refresh_count' not in st.session_state:
    st.session_state.refresh_count = 0

st.session_state.refresh_count += 1

# Load all data (no caching for real-time updates)
df_metrics = load_metrics()
df_fraud = load_fraud_alerts()
df_sessions = load_sessions()
df_products = load_product_analytics()

if df_metrics.empty:
    st.warning("⏳ No data available yet. Waiting for Spark streaming jobs...")
    st.info("Make sure all 4 Spark streaming jobs are running!")
else:
    # Top-level metrics
    col1, col2, col3, col4, col5 = st.columns(5)
    
    total_events = int(df_metrics['event_count'].sum())
    total_users = int(df_metrics['unique_users'].sum())
    total_sessions = int(df_metrics['active_sessions'].sum())
    total_cart_adds = int(df_metrics['adds_to_cart'].sum())
    fraud_count = len(df_fraud)
    
    col1.metric("Total Events", f"{total_events:,}")
    col2.metric("Active Users", f"{total_users:,}")
    col3.metric("Active Sessions", f"{total_sessions:,}")
    col4.metric("Cart Additions", f"{total_cart_adds:,}")
    col5.metric("🚨 Fraud Alerts", f"{fraud_count}", delta=f"{fraud_count} alerts" if fraud_count > 0 else None)
    
    # Create tabs for different views
    tab1, tab2, tab3, tab4 = st.tabs(["📈 Real-time Metrics", "👤 User Sessions", "⚠️ Fraud Detection", "🏆 Top Products"])
    
    with tab1:
        st.subheader("Event Count by Category Over Time")
        fig = px.line(df_metrics, x='window_start', y='event_count', 
                      color='category', title='Real-time Events by Category')
        st.plotly_chart(fig, use_container_width=True)
        
        col1, col2 = st.columns(2)
        with col1:
            st.subheader("Top Categories by Activity")
            top_categories = df_metrics.groupby('category').agg({
                'event_count': 'sum',
                'unique_users': 'sum'
            }).sort_values('event_count', ascending=False).head(10)
            st.dataframe(top_categories, use_container_width=True)
        
        with col2:
            st.subheader("Category Distribution")
            category_dist = df_metrics.groupby('category')['event_count'].sum()
            fig_pie = px.pie(values=category_dist.values, names=category_dist.index, 
                            title='Event Distribution by Category')
            st.plotly_chart(fig_pie, use_container_width=True)
    
    with tab2:
        st.subheader("Recent User Sessions")
        if not df_sessions.empty:
            st.dataframe(df_sessions, use_container_width=True)
            
            col1, col2 = st.columns(2)
            with col1:
                avg_duration = df_sessions['session_duration_seconds'].mean()
                st.metric("Avg Session Duration", f"{avg_duration:.1f}s")
            with col2:
                avg_events = df_sessions['events_count'].mean()
                st.metric("Avg Events per Session", f"{avg_events:.1f}")
        else:
            st.info("No session data available yet")
    
    with tab3:
        st.subheader("Fraud Detection Alerts")
        if not df_fraud.empty:
            st.warning(f"⚠️ {len(df_fraud)} suspicious activities detected in the last hour!")
            st.dataframe(df_fraud, use_container_width=True)
        else:
            st.success("✅ No suspicious activity detected")
    
    with tab4:
        st.subheader("Top Products by Views")
        if not df_products.empty:
            st.dataframe(df_products, use_container_width=True)
            
            col1, col2 = st.columns(2)
            with col1:
                fig_products = px.bar(df_products.head(10), x='product_name', y='view_count',
                                     color='category', title='Top 10 Products by Views')
                fig_products.update_xaxes(tickangle=-45)
                st.plotly_chart(fig_products, use_container_width=True)
            
            with col2:
                total_potential_revenue = df_products['potential_revenue'].sum()
                st.metric("Potential Revenue (in cart)", f"${total_potential_revenue:,.2f}")
                
                conversion_rate = (df_products['cart_adds'].sum() / df_products['view_count'].sum() * 100) if df_products['view_count'].sum() > 0 else 0
                st.metric("Add-to-Cart Rate", f"{conversion_rate:.2f}%")
        else:
            st.info("No product analytics data available yet")

# Auto-refresh mechanism
st.markdown("---")
st.caption("Dashboard auto-refreshes every 10 seconds")
time.sleep(10)
st.rerun()