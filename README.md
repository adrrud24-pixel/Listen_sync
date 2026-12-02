# ListenSync

Listen im lokalen Netzwerk teilen – per MQTT, mit Auto-Nummerierung (Enter → `2. `, `3. ` …).

## 1. MQTT-Broker (einmalig, auf EINEM Gerät im Netz)
Installiere Mosquitto (https://mosquitto.org/download/) und lege eine `mosquitto.conf` an:

    listener 1883 0.0.0.0
    allow_anonymous true
    persistence true
    persistence_location C:\\mosquitto\\data\\     (Linux/Mac: /var/lib/mosquitto/ bzw. ein eigener Ordner)

Mit `persistence true` überstehen die Listen auch einen Neustart des Brokers.
Zusätzlich speichert jede ListenSync-App ihre Listen lokal in
`~/.listensync_lists.json` und gleicht sie beim Verbinden mit dem Broker ab
(verlorene oder offline geänderte Listen werden automatisch wieder hochgeladen).

Start: `mosquitto -c mosquitto.conf`  (Port 1883 in der Firewall freigeben).

## 2. Programm starten / bauen
    pip install -r requirements.txt
    python listensync.py            # direkt starten

**Windows (.exe):**

    pyinstaller --noconfirm --onefile --windowed --name ListenSync listensync.py
    -> dist\ListenSync.exe

**macOS (.app):** (muss auf einem Mac gebaut werden)

    pyinstaller --noconfirm --windowed --name ListenSync listensync.py
    -> dist/ListenSync.app   (beim ersten Start: Rechtsklick -> Öffnen)

PyInstaller kann nicht für das jeweils andere System bauen. Mit dem
mitgelieferten GitHub-Workflow (`.github/workflows/build.yml`) werden beide
automatisch gebaut.

## 3. Benutzen
Auf jedem Gerät: **Einstellungen** → Name + IP des Broker-Geräts eintragen.
- **Neue Liste / Löschen** links, Löschen nur durch den Besitzer.
- **Bearbeiten darf:** „Nur ich“ oder „Alle im Netzwerk“ (nur der Besitzer kann das ändern).
- Enter erzeugt automatisch die nächste Nummer, Nummern werden bei Änderungen neu durchgezählt.

Hinweis: Die Rechte werden von den Programmen selbst geprüft; ein offener Broker erzwingt sie nicht kryptografisch.
