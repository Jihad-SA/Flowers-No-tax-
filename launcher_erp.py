# -*- coding: utf-8 -*-
"""
مشغل سطح مكتب بسيط لنظام بوتيك الورد ERP.
- تشغيل/إيقاف السيرفر المحلي
- فتح الرابط مباشرة في المتصفح
- إنشاء نسخة احتياطية قبل التشغيل
"""
import os
import socket
import threading
import time
import urllib.request
import webbrowser
import tkinter as tk
from tkinter import messagebox

import uvicorn

# مهم جداً مع PyInstaller: نعطل log_config الافتراضي داخل Uvicorn في start_server
# حتى لا يظهر الخطأ: Unable to configure formatter 'default'
import main_erp_deploy_ready as erp

HOST = os.environ.get("ERP_HOST", "127.0.0.1")
DEFAULT_PORT = int(os.environ.get("ERP_PORT", "8000"))

server = None
server_thread = None
current_port = DEFAULT_PORT


def is_port_free(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.3)
        return sock.connect_ex((host, port)) != 0


def find_port(start: int = DEFAULT_PORT) -> int:
    for port in range(start, start + 50):
        if is_port_free(HOST, port):
            return port
    raise RuntimeError("لا يوجد منفذ متاح لتشغيل النظام")


def wait_until_ready(url: str, timeout: float = 12.0) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(url + "/health", timeout=1.0) as response:
                return response.status == 200
        except Exception:
            time.sleep(0.25)
    return False


def set_status(text: str):
    status_var.set(text)
    root.update_idletasks()


def start_server():
    global server, server_thread, current_port
    if server_thread and server_thread.is_alive():
        open_browser()
        return

    try:
        current_port = find_port(DEFAULT_PORT)
        erp.backup_database("launcher_start")
        erp.cleanup_old_backups()
        config = uvicorn.Config(erp.app, host=HOST, port=current_port, log_level="warning", access_log=False, log_config=None)
        server = uvicorn.Server(config)

        def run():
            try:
                server.run()
            except Exception as exc:
                erp.logger.exception("Launcher server failed")
                root.after(0, lambda: messagebox.showerror("خطأ تشغيل", f"تعذر تشغيل النظام:\n{exc}"))
                root.after(0, lambda: set_status("توقف بسبب خطأ"))

        server_thread = threading.Thread(target=run, daemon=True)
        server_thread.start()
        set_status("جاري التشغيل...")
        url = get_url()
        if wait_until_ready(url):
            set_status(f"النظام يعمل على {url}")
            webbrowser.open(url)
        else:
            set_status("بدأ التشغيل، لكن التحقق من الجاهزية تأخر")
            webbrowser.open(url)
    except Exception as exc:
        erp.logger.exception("Launcher start failed")
        messagebox.showerror("خطأ", str(exc))
        set_status("لم يعمل النظام")


def stop_server():
    global server
    if server:
        server.should_exit = True
        set_status("تم طلب إيقاف النظام...")
        time.sleep(0.8)
    set_status("النظام متوقف")


def open_browser():
    webbrowser.open(get_url())


def make_backup():
    path = erp.backup_database("manual_launcher")
    if path:
        messagebox.showinfo("نسخة احتياطية", f"تم إنشاء النسخة الاحتياطية:\n{path}")
    else:
        messagebox.showerror("نسخة احتياطية", "تعذر إنشاء النسخة الاحتياطية")


def get_url() -> str:
    return f"http://127.0.0.1:{current_port}"


def on_exit():
    try:
        stop_server()
    finally:
        root.destroy()


root = tk.Tk()
root.title("بوتيك الورد ERP - تشغيل النظام")
root.geometry("430x290")
root.resizable(False, False)
root.configure(bg="#f8fafc")

status_var = tk.StringVar(value="النظام متوقف")

container = tk.Frame(root, bg="#f8fafc", padx=24, pady=22)
container.pack(fill="both", expand=True)

title = tk.Label(container, text="بوتيك الورد ERP", bg="#f8fafc", fg="#0f172a", font=("Tahoma", 20, "bold"))
title.pack(anchor="center")

subtitle = tk.Label(container, text="مشغل محلي آمن - تشغيل / فتح الرابط / خروج", bg="#f8fafc", fg="#64748b", font=("Tahoma", 10))
subtitle.pack(anchor="center", pady=(4, 18))

status = tk.Label(container, textvariable=status_var, bg="#e2e8f0", fg="#0f172a", font=("Tahoma", 10, "bold"), padx=12, pady=9)
status.pack(fill="x", pady=(0, 16))

btn_frame = tk.Frame(container, bg="#f8fafc")
btn_frame.pack(fill="x")

btn_style = {"font": ("Tahoma", 11, "bold"), "height": 2, "bd": 0, "cursor": "hand2"}

tk.Button(btn_frame, text="تشغيل وفتح النظام", command=start_server, bg="#0f766e", fg="white", **btn_style).grid(row=0, column=0, sticky="ew", padx=5, pady=5)
tk.Button(btn_frame, text="فتح الرابط", command=open_browser, bg="#1e293b", fg="white", **btn_style).grid(row=0, column=1, sticky="ew", padx=5, pady=5)
tk.Button(btn_frame, text="نسخة احتياطية", command=make_backup, bg="#f59e0b", fg="white", **btn_style).grid(row=1, column=0, sticky="ew", padx=5, pady=5)
tk.Button(btn_frame, text="إيقاف", command=stop_server, bg="#be123c", fg="white", **btn_style).grid(row=1, column=1, sticky="ew", padx=5, pady=5)

btn_frame.grid_columnconfigure(0, weight=1)
btn_frame.grid_columnconfigure(1, weight=1)

footer = tk.Label(container, text="البيانات والنسخ الاحتياطية تحفظ بجانب البرنامج داخل مجلد erp_data", bg="#f8fafc", fg="#64748b", font=("Tahoma", 9))
footer.pack(anchor="center", pady=(14, 0))

root.protocol("WM_DELETE_WINDOW", on_exit)

if __name__ == "__main__":
    root.mainloop()
