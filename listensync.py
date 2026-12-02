#!/usr/bin/env python3
"""
ListenSync - Listen im lokalen Netzwerk teilen (ueber MQTT)

- Listen erstellen / loeschen
- Automatische Nummerierung (1. 2. 3. ...) bei Enter
- Pro Liste einstellbar, wer bearbeiten darf: "Nur ich" oder "Alle im Netzwerk"
- Synchronisation in Echtzeit ueber einen MQTT-Broker (z. B. Mosquitto)

Hinweis zur Sicherheit: Die Rechte werden von jeder ListenSync-Instanz
geprueft (kooperativ). Ein MQTT-Broker ohne Benutzerverwaltung kann sie
nicht technisch erzwingen. Fuer ein Heim-/Firmennetz mit vertrauenswuerdigen
Geraeten ist das ausreichend.
"""

import json
import os
import queue
import re
import socket
import tkinter as tk
import uuid
from tkinter import messagebox, simpledialog, ttk

import paho.mqtt.client as mqtt

APP_NAME = "ListenSync"
TOPIC_PREFIX = "listensync/lists/"
CONFIG_PATH = os.path.join(os.path.expanduser("~"), ".listensync.json")
LISTS_PATH = os.path.join(os.path.expanduser("~"), ".listensync_lists.json")

# Zeile beginnt mit Nummer: "3. " oder nur "3."
PREFIX_RE = re.compile(r"^(\d+)\.(?: |$)")

PERM_LABELS = {"owner": "Nur ich", "all": "Alle im Netzwerk"}
PERM_VALUES = {v: k for k, v in PERM_LABELS.items()}


# --------------------------------------------------------------------------
# Konfiguration
# --------------------------------------------------------------------------
def load_config():
    cfg = {
        "client_id": uuid.uuid4().hex,
        "name": socket.gethostname(),
        "host": "localhost",
        "port": 1883,
    }
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            cfg.update(json.load(f))
    except (OSError, ValueError):
        pass
    save_config(cfg)
    return cfg


def save_config(cfg):
    try:
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(cfg, f, indent=2)
    except OSError:
        pass


def load_lists():
    try:
        with open(LISTS_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        return {k: v for k, v in data.items() if isinstance(v, dict) and "text" in v}
    except (OSError, ValueError, AttributeError):
        return {}


def save_lists(lists):
    """Atomar speichern, damit die Datei nie halb geschrieben ist."""
    tmp = LISTS_PATH + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(lists, f, ensure_ascii=False)
        os.replace(tmp, LISTS_PATH)
    except OSError:
        pass


# --------------------------------------------------------------------------
# MQTT
# --------------------------------------------------------------------------
class Backend:
    """Kapselt die MQTT-Verbindung. Nachrichten landen in einer Queue,
    damit die GUI sie im Hauptthread verarbeiten kann."""

    def __init__(self, cfg, inbox):
        self.cfg = cfg
        self.inbox = inbox
        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id="listensync-" + cfg["client_id"],
        )
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)
        self.last_info = None

    def start(self):
        try:
            self.client.connect_async(self.cfg["host"], int(self.cfg["port"]), keepalive=30)
            self.client.loop_start()
        except Exception as e:  # noqa: BLE001
            self.inbox.put(("status", f"Fehler: {e}"))

    def stop(self):
        try:
            if self.last_info is not None and self.client.is_connected():
                self.last_info.wait_for_publish(timeout=1.5)
        except Exception:  # noqa: BLE001
            pass
        try:
            self.client.loop_stop()
            self.client.disconnect()
        except Exception:  # noqa: BLE001
            pass

    def publish_list(self, data):
        self.last_info = self.client.publish(
            TOPIC_PREFIX + data["id"], json.dumps(data), qos=1, retain=True
        )

    def delete_list(self, list_id, owner_id):
        topic = TOPIC_PREFIX + list_id
        tomb = {"id": list_id, "deleted": True, "author": owner_id, "owner_id": owner_id}
        # 1) Alle aktuell verbundenen Geraete informieren
        self.client.publish(topic, json.dumps(tomb), qos=1, retain=False)
        # 2) Gespeicherte (retained) Liste vom Broker entfernen
        self.client.publish(topic, b"", qos=1, retain=True)

    # --- Callbacks (laufen im MQTT-Thread) ---
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code.is_failure:
            self.inbox.put(("status", f"Verbindung abgelehnt: {reason_code}"))
            return
        client.subscribe(TOPIC_PREFIX + "#", qos=1)
        self.inbox.put(("connected", f"{self.cfg['host']}:{self.cfg['port']}"))

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties=None):
        self.inbox.put(("status", "Nicht verbunden - versuche erneut ..."))

    def _on_message(self, client, userdata, msg):
        if not msg.payload:
            return
        try:
            data = json.loads(msg.payload.decode("utf-8"))
            if isinstance(data, dict) and "id" in data:
                self.inbox.put(("list", data))
        except (ValueError, UnicodeDecodeError):
            pass


# --------------------------------------------------------------------------
# GUI
# --------------------------------------------------------------------------
class App:
    def __init__(self, root):
        self.root = root
        self.cfg = load_config()
        self.me = self.cfg["client_id"]
        self.inbox = queue.Queue()
        self.backend = None
        self.lists = load_lists()   # id -> dict (lokal gespeichert)
        self.seen = {}       # id -> (ver, author) laut Broker seit letzter Verbindung
        self.order = []      # ids in Listbox-Reihenfolge
        self.current = None
        self.applying = False
        self.save_job = None

        root.title(APP_NAME)
        root.geometry("900x560")
        root.minsize(640, 400)
        self._build_ui()
        self._refresh_list()
        self._connect()
        self._poll()
        root.protocol("WM_DELETE_WINDOW", self._on_close)

    # ---------- UI ----------
    def _build_ui(self):
        top = ttk.Frame(self.root, padding=(8, 6))
        top.pack(fill="x")
        self.status_var = tk.StringVar(value="Verbinde ...")
        ttk.Label(top, textvariable=self.status_var).pack(side="left")
        ttk.Button(top, text="Einstellungen", command=self._open_settings).pack(side="right")

        paned = ttk.PanedWindow(self.root, orient="horizontal")
        paned.pack(fill="both", expand=True, padx=8, pady=(0, 8))

        # links: Listen
        left = ttk.Frame(paned)
        paned.add(left, weight=1)
        self.listbox = tk.Listbox(left, exportselection=False, activestyle="none")
        self.listbox.pack(fill="both", expand=True)
        self.listbox.bind("<<ListboxSelect>>", self._on_select)
        btns = ttk.Frame(left)
        btns.pack(fill="x", pady=(6, 0))
        ttk.Button(btns, text="Neue Liste", command=self._new_list).pack(side="left", expand=True, fill="x")
        ttk.Button(btns, text="Löschen", command=self._delete_list).pack(side="left", expand=True, fill="x", padx=(6, 0))

        # rechts: Editor
        right = ttk.Frame(paned)
        paned.add(right, weight=3)
        head = ttk.Frame(right)
        head.pack(fill="x", pady=(0, 6))
        self.title_var = tk.StringVar(value="Keine Liste ausgewählt")
        ttk.Label(head, textvariable=self.title_var, font=("TkDefaultFont", 13, "bold")).pack(side="left")
        self.perm_var = tk.StringVar()
        self.perm_box = ttk.Combobox(head, textvariable=self.perm_var, state="disabled", width=18,
                                     values=list(PERM_LABELS.values()))
        self.perm_box.pack(side="right")
        self.perm_box.bind("<<ComboboxSelected>>", self._on_perm_change)
        ttk.Label(head, text="Bearbeiten darf:").pack(side="right", padx=(0, 6))

        self.owner_var = tk.StringVar()
        ttk.Label(right, textvariable=self.owner_var, foreground="#666").pack(anchor="w")

        frame = ttk.Frame(right)
        frame.pack(fill="both", expand=True, pady=(6, 0))
        self.text = tk.Text(frame, wrap="word", undo=False, font=("TkDefaultFont", 12), state="disabled")
        sb = ttk.Scrollbar(frame, command=self.text.yview)
        self.text.configure(yscrollcommand=sb.set)
        sb.pack(side="right", fill="y")
        self.text.pack(side="left", fill="both", expand=True)

        self.text.bind("<Return>", self._on_return)
        self.text.bind("<KP_Enter>", self._on_return)
        self.text.bind("<BackSpace>", self._on_backspace)
        self.text.bind("<KeyRelease>", lambda e: self._on_edit())
        self.text.bind("<<Paste>>", lambda e: self.root.after(20, self._on_edit))
        self.text.bind("<<Cut>>", lambda e: self.root.after(20, self._on_edit))
        self.text.bind("<FocusIn>", self._on_focus)

    # ---------- Verbindung ----------
    def _connect(self):
        if self.backend:
            self.backend.stop()
        self.status_var.set(f"Verbinde mit {self.cfg['host']}:{self.cfg['port']} ...")
        self.backend = Backend(self.cfg, self.inbox)
        self.backend.start()

    def _poll(self):
        try:
            while True:
                kind, payload = self.inbox.get_nowait()
                if kind == "status":
                    self.status_var.set(payload)
                elif kind == "connected":
                    self.status_var.set(f"Verbunden mit {payload}  |  Du bist: {self.cfg['name']}")
                    # Broker liefert gespeicherte Listen; danach abgleichen
                    self.seen.clear()
                    self.root.after(2000, self._reconcile)
                elif kind == "list":
                    self._handle_incoming(payload)
        except queue.Empty:
            pass
        self.root.after(100, self._poll)

    def _on_close(self):
        self._flush_publish()
        save_lists(self.lists)
        if self.backend:
            self.backend.stop()
        self.root.destroy()

    # ---------- Eingehende Daten + Rechtepruefung ----------
    def _handle_incoming(self, d):
        lid = d.get("id")
        cur = self.lists.get(lid)
        if not d.get("deleted") and "ver" in d and "author" in d:
            self.seen[lid] = (d["ver"], d["author"])

        if d.get("deleted"):
            # Loeschen nur durch den Besitzer
            if cur and d.get("author") == cur["owner_id"]:
                del self.lists[lid]
                self._after_change(lid, removed=True)
            return

        required = ("name", "owner_id", "edit", "text", "ver", "author")
        if any(k not in d for k in required):
            return

        if cur is None:
            self.lists[lid] = d
        else:
            if (d["ver"], d["author"]) <= (cur["ver"], cur["author"]):
                return  # alt oder eigenes Echo
            if d["owner_id"] != cur["owner_id"]:
                return
            if d["author"] != cur["owner_id"]:
                # Andere duerfen nur den Text aendern - und nur wenn erlaubt
                if cur["edit"] != "all":
                    return
                if d["edit"] != cur["edit"] or d["name"] != cur["name"]:
                    return
            self.lists[lid] = d
        self._after_change(lid)

    def _reconcile(self):
        """Lokalen Stand mit dem Broker abgleichen (Broker-Neustart, Offline-Aenderungen)."""
        got_any = bool(self.seen)
        for lid in list(self.lists):
            d = self.lists[lid]
            key = (d["ver"], d["author"])
            known = self.seen.get(lid)
            if known is None:
                if d["owner_id"] != self.me and got_any:
                    del self.lists[lid]  # wurde vom Besitzer geloescht
                    continue
                if self._editable(d):
                    self.backend.publish_list(d)  # Broker hat sie verloren
            elif known < key and self._editable(d):
                self.backend.publish_list(d)      # lokal neuer als Broker
        save_lists(self.lists)
        if self.current not in self.lists:
            self.current = None
            self._load_editor()
        self._refresh_list()

    def _after_change(self, lid, removed=False):
        save_lists(self.lists)
        self._refresh_list()
        if removed and lid == self.current:
            self.current = None
            self._load_editor()
        elif lid == self.current:
            self._load_editor(keep_cursor=True)

    # ---------- Listenansicht ----------
    def _refresh_list(self):
        self.order = sorted(self.lists, key=lambda i: self.lists[i]["name"].lower())
        self.listbox.delete(0, "end")
        for lid in self.order:
            d = self.lists[lid]
            mine = d["owner_id"] == self.me
            label = d["name"]
            label += "  (meine)" if mine else f"  ({d.get('owner_name', '?')})"
            if d["edit"] == "owner" and not mine:
                label += "  🔒"
            self.listbox.insert("end", label)
        if self.current in self.order:
            idx = self.order.index(self.current)
            self.listbox.selection_set(idx)
        elif self.current is not None:
            self.current = None
            self._load_editor()

    def _on_select(self, _e=None):
        sel = self.listbox.curselection()
        if not sel:
            return
        self._flush_publish()
        self.current = self.order[sel[0]]
        self._load_editor()

    # ---------- Editor ----------
    def _editable(self, d=None):
        d = d or self.lists.get(self.current)
        return bool(d) and (d["owner_id"] == self.me or d["edit"] == "all")

    def _load_editor(self, keep_cursor=False):
        d = self.lists.get(self.current)
        self.applying = True
        try:
            if not d:
                self.title_var.set("Keine Liste ausgewählt")
                self.owner_var.set("")
                self.perm_box.configure(state="disabled")
                self.perm_var.set("")
                self.text.configure(state="normal")
                self.text.delete("1.0", "end")
                self.text.configure(state="disabled")
                return
            mine = d["owner_id"] == self.me
            self.title_var.set(d["name"])
            self.owner_var.set("Besitzer: " + ("du" if mine else d.get("owner_name", "?")))
            self.perm_var.set(PERM_LABELS.get(d["edit"], "Nur ich"))
            self.perm_box.configure(state="readonly" if mine else "disabled")

            self.text.configure(state="normal")
            if self.text.get("1.0", "end-1c") != d["text"]:
                cursor = self.text.index("insert")
                self.text.delete("1.0", "end")
                self.text.insert("1.0", d["text"])
                if keep_cursor:
                    try:
                        self.text.mark_set("insert", cursor)
                    except tk.TclError:
                        pass
            if not self._editable(d):
                self.text.configure(state="disabled")
        finally:
            self.applying = False

    def _on_focus(self, _e=None):
        d = self.lists.get(self.current)
        if d and self._editable(d) and not self.text.get("1.0", "end-1c").strip():
            self.text.insert("1.0", "1. ")
            self._on_edit()

    # ---------- Auto-Nummerierung ----------
    def _on_return(self, _e):
        if not self._editable():
            return "break"
        if self.text.tag_ranges("sel"):
            self.text.delete("sel.first", "sel.last")
        ls = self.text.index("insert linestart")
        le = self.text.index("insert lineend")
        line = self.text.get(ls, le)
        m = PREFIX_RE.match(line)
        if m and m.end() == len(line):
            return "break"  # leerer Punkt: keine weiteren leeren Nummern erzeugen
        n = int(m.group(1)) + 1 if m else int(ls.split(".")[0]) + 1
        self.text.insert("insert", f"\n{n}. ")
        self._on_edit()
        self.text.see("insert")
        return "break"

    def _on_backspace(self, _e):
        if not self._editable():
            return "break"
        if self.text.tag_ranges("sel"):
            return None
        ls = self.text.index("insert linestart")
        le = self.text.index("insert lineend")
        line = self.text.get(ls, le)
        m = PREFIX_RE.match(line)
        if m and m.end() == len(line) and self.text.compare("insert", "==", le):
            # Nur noch "3. " in der Zeile -> ganze Zeile entfernen
            if int(ls.split(".")[0]) > 1:
                self.text.delete(f"{ls} -1c", le)
            self.root.after(5, self._on_edit)
            return "break"
        return None

    def _renumber(self):
        cl, cc = map(int, self.text.index("insert").split("."))
        lines = self.text.get("1.0", "end-1c").split("\n")
        for i, line in enumerate(lines, start=1):
            new = f"{i}. "
            m = PREFIX_RE.match(line)
            old_len = m.end() if m else 0
            if m and line[:old_len] == new:
                continue
            self.text.delete(f"{i}.0", f"{i}.{old_len}")
            self.text.insert(f"{i}.0", new)
            if i == cl:
                cc = cc + len(new) - old_len if cc >= old_len else min(cc, len(new))
        self.text.mark_set("insert", f"{cl}.{max(cc, 0)}")

    # ---------- Bearbeiten + Senden ----------
    def _on_edit(self):
        if self.applying or not self.current:
            return
        d = self.lists.get(self.current)
        if not d or not self._editable(d):
            return
        self._renumber()
        new = self.text.get("1.0", "end-1c")
        if new != d["text"]:
            d["text"] = new
            save_lists(self.lists)
            self._schedule_publish(self.current)

    def _schedule_publish(self, lid):
        if self.save_job:
            self.root.after_cancel(self.save_job)
        self.save_job = self.root.after(300, lambda: self._publish(lid))

    def _flush_publish(self):
        if self.save_job:
            self.root.after_cancel(self.save_job)
            self.save_job = None
            if self.current:
                self._publish(self.current)

    def _publish(self, lid):
        self.save_job = None
        d = self.lists.get(lid)
        if not d:
            return
        d["ver"] += 1
        d["author"] = self.me
        d["author_name"] = self.cfg["name"]
        save_lists(self.lists)
        self.backend.publish_list(d)

    # ---------- Aktionen ----------
    def _new_list(self):
        name = simpledialog.askstring("Neue Liste", "Name der Liste:", parent=self.root)
        if not name or not name.strip():
            return
        lid = uuid.uuid4().hex
        d = {
            "id": lid,
            "name": name.strip(),
            "owner_id": self.me,
            "owner_name": self.cfg["name"],
            "edit": "owner",
            "text": "1. ",
            "ver": 1,
            "author": self.me,
            "author_name": self.cfg["name"],
        }
        self.lists[lid] = d
        save_lists(self.lists)
        self.backend.publish_list(d)
        self.current = lid
        self._refresh_list()
        self._load_editor()
        self.text.focus_set()
        self.text.mark_set("insert", "end-1c")

    def _delete_list(self):
        d = self.lists.get(self.current)
        if not d:
            return
        if d["owner_id"] != self.me:
            messagebox.showinfo(APP_NAME, "Nur der Besitzer kann diese Liste löschen.")
            return
        if not messagebox.askyesno(APP_NAME, f"Liste „{d['name']}“ für alle löschen?"):
            return
        if self.save_job:
            self.root.after_cancel(self.save_job)
            self.save_job = None
        self.backend.delete_list(d["id"], self.me)
        del self.lists[d["id"]]
        save_lists(self.lists)
        self.current = None
        self._refresh_list()
        self._load_editor()

    def _on_perm_change(self, _e=None):
        d = self.lists.get(self.current)
        if not d or d["owner_id"] != self.me:
            return
        d["edit"] = PERM_VALUES.get(self.perm_var.get(), "owner")
        self._flush_publish()
        self._publish(d["id"])
        self._refresh_list()

    def _open_settings(self):
        win = tk.Toplevel(self.root)
        win.title("Einstellungen")
        win.transient(self.root)
        win.resizable(False, False)
        frm = ttk.Frame(win, padding=12)
        frm.pack()
        vars_ = {}
        for row, (key, label) in enumerate(
            [("name", "Dein Name"), ("host", "MQTT-Broker (IP/Host)"), ("port", "Port")]
        ):
            ttk.Label(frm, text=label).grid(row=row, column=0, sticky="w", pady=4)
            v = tk.StringVar(value=str(self.cfg[key]))
            ttk.Entry(frm, textvariable=v, width=28).grid(row=row, column=1, padx=(8, 0))
            vars_[key] = v

        def save():
            try:
                port = int(vars_["port"].get())
            except ValueError:
                messagebox.showerror(APP_NAME, "Port muss eine Zahl sein.", parent=win)
                return
            self.cfg["name"] = vars_["name"].get().strip() or socket.gethostname()
            self.cfg["host"] = vars_["host"].get().strip() or "localhost"
            self.cfg["port"] = port
            save_config(self.cfg)
            win.destroy()
            self._connect()

        ttk.Button(frm, text="Speichern & neu verbinden", command=save).grid(
            row=3, column=0, columnspan=2, pady=(10, 0), sticky="ew"
        )


def main():
    root = tk.Tk()
    App(root)
    root.mainloop()


if __name__ == "__main__":
    main()
