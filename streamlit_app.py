"""Entry point cho Streamlit Community Cloud & Hugging Face Spaces."""
import os
import runpy

APP_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "src", "dashboard", "app.py")
runpy.run_path(APP_PATH, run_name="__main__")
