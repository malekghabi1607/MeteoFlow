"""Figures MeteoFlow (SVG -> PDF via rsvg-convert)."""
import subprocess
OUT = '/home/claude/meteoflow/docs/latex/Resources/'
OR, ORF, ORC, TX, GR, BD, GC, RED = '#E67E22', '#B35A12', '#FDF2E7', '#333333', '#595959', '#BFBFBF', '#F7F7F7', '#C0392B'
F = "font-family='Inter, sans-serif'"

def svg(w, h, body):
    return f"""<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 {w} {h}' width='{w}' height='{h}' {F} font-size='13'>
<defs>
<marker id='a' viewBox='0 0 10 10' refX='9' refY='5' markerWidth='7' markerHeight='7' orient='auto-start-reverse'><path d='M0,0 L10,5 L0,10 z' fill='{GR}'/></marker>
<marker id='r' viewBox='0 0 10 10' refX='9' refY='5' markerWidth='7' markerHeight='7' orient='auto-start-reverse'><path d='M0,0 L10,5 L0,10 z' fill='{RED}'/></marker>
<marker id='o' viewBox='0 0 10 10' refX='9' refY='5' markerWidth='7' markerHeight='7' orient='auto-start-reverse'><path d='M0,0 L10,5 L0,10 z' fill='{OR}'/></marker>
</defs>
<rect width='{w}' height='{h}' fill='white'/>
{body}</svg>"""

def box(x, y, w, h, title, sub=None, stroke=OR, fill='white', tcol=TX, bold=True, r=8, fs=13):
    s = f"<rect x='{x}' y='{y}' width='{w}' height='{h}' rx='{r}' fill='{fill}' stroke='{stroke}' stroke-width='1.6'/>"
    cy = y + h / 2 + (-4 if sub else 5)
    s += f"<text x='{x+w/2}' y='{cy}' text-anchor='middle' font-weight='{700 if bold else 400}' font-size='{fs}' fill='{tcol}'>{title}</text>"
    if sub:
        s += f"<text x='{x+w/2}' y='{cy+16}' text-anchor='middle' font-size='10.5' fill='{GR}'>{sub}</text>"
    return s

def group(x, y, w, h, label, stroke=BD, fill=GC, dash=None, lcol=GR):
    d = f" stroke-dasharray='{dash}'" if dash else ''
    return (f"<rect x='{x}' y='{y}' width='{w}' height='{h}' rx='10' fill='{fill}' stroke='{stroke}' stroke-width='1.2'{d}/>"
            f"<text x='{x+12}' y='{y+20}' font-size='11.5' font-weight='700' fill='{lcol}'>{label}</text>")

def arrow(d, red=False, label=None, lx=0, ly=0, anchor='middle', col=None):
    m, c = ('r', RED) if red else ('a', GR)
    dash = " stroke-dasharray='6 4'" if red else ''
    s = f"<path d='{d}' fill='none' stroke='{c}' stroke-width='1.5'{dash} marker-end='url(#{m})'/>"
    if label:
        s += f"<text x='{lx}' y='{ly}' text-anchor='{anchor}' font-size='10.5' fill='{col or (RED if red else GR)}'>{label}</text>"
    return s

def save(name, content):
    p = OUT + name
    open(p + '.svg', 'w').write(content)
    subprocess.run(['rsvg-convert', '-f', 'pdf', '-o', p + '.pdf', p + '.svg'], check=True)
    subprocess.run(['rsvg-convert', '-z', '2', '-o', '/tmp/tx/' + name + '.png', p + '.svg'], check=True)

# ------------------------------------------------------------------ logo
def logo():
    icon = f"""<rect x='0' y='0' width='96' height='96' rx='22' fill='{OR}'/>
<path d='M28,52 a14,14 0 0 1 4,-27 a19,19 0 0 1 36,6 a11,11 0 0 1 0,21 z' fill='white'/>
<path d='M20,64 q9,-7 18,0 t18,0 t18,0' fill='none' stroke='white' stroke-width='6' stroke-linecap='round'/>
<path d='M20,79 q9,-7 18,0 t18,0 t18,0' fill='none' stroke='white' stroke-width='6' stroke-linecap='round' opacity='0.75'/>"""
    body = icon + f"<text x='116' y='68' font-size='62' font-weight='700' fill='{TX}' letter-spacing='-1'>Meteo<tspan fill='{OR}'>Flow</tspan></text>"
    s = f"<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 440 96' width='440' height='96' {F}>{body}</svg>"
    save('logo-meteoflow', s)

# ------------------------------------------------------------------ architecture
def architecture():
    b = ''
    b += group(195, 15, 1040, 470, 'docker compose up', stroke='#999999', fill='white', dash='6 5')
    b += group(20, 60, 140, 380, 'Externe', fill=GC)
    b += box(30, 95, 120, 60, 'Open-Meteo', 'API Archive')
    b += box(30, 300, 120, 60, 'Open-Meteo', 'API actuelle')
    b += group(205, 45, 165, 210, 'Lots — historique', fill=ORC, stroke=OR, lcol=ORF)
    b += box(215, 95, 145, 60, 'batch.py', 'nettoyage, validation')
    b += box(215, 190, 145, 50, 'data/raw', 'JSON Lines (brut)', stroke=GR)
    b += group(205, 265, 165, 200, 'Flux — collecte', fill=ORC, stroke=OR, lcol=ORF)
    b += box(215, 300, 145, 60, 'producer.py', 'live · replay · test')
    b += box(215, 395, 145, 50, 'data/replay', 'historique réel (JSONL)', stroke=GR)
    b += group(405, 265, 200, 200, 'Kafka (KRaft)', fill=GC)
    b += box(420, 300, 170, 50, 'meteo.measurements', 'clé = station_id', fs=12)
    b += box(420, 390, 170, 50, 'meteo.rejects', 'messages invalides', stroke=RED, fs=12)
    b += group(625, 265, 165, 200, 'Flux — stockage', fill=ORC, stroke=OR, lcol=ORF)
    b += box(635, 300, 145, 60, 'consumer.py', 'offset après écriture')
    b += group(820, 35, 180, 230, 'PostgreSQL', fill=GC)
    for i, t in enumerate(['stations', 'measurements', 'rejects']):
        b += box(835, 70 + i * 60, 150, 42, t, stroke=ORF, bold=False, fs=12.5, r=5)
    b += group(820, 290, 180, 175, 'Redis', fill=GC)
    for i, t in enumerate(['meteo:latest:*', 'meteo:ranking:temp', 'meteo:stats:*']):
        b += box(835, 320 + i * 46, 150, 36, t, stroke=ORF, bold=False, fs=11.5, r=5)
    b += box(1050, 215, 165, 70, 'Streamlit', '3 vues (D-21)', stroke=TX, fs=13)
    b += arrow('M150,125 H213')
    b += arrow('M287,155 V188', label='écrit', lx=293, ly=176, anchor='start')
    b += arrow('M360,125 H818', label='INSERT … ON CONFLICT (mesures, rejets du lot)', lx=590, ly=117)
    b += arrow('M150,330 H213', label='live', lx=176, ly=348)
    b += arrow('M287,395 V362', label='mode replay', lx=293, ly=385, anchor='start')
    b += arrow('M360,325 H418')
    b += arrow('M360,345 H385 V415 H418', red=True, label='réponse inexploitable', lx=505, ly=457)
    b += arrow('M590,325 H633')
    b += arrow('M700,360 V415 H592', red=True, label='invalide', lx=708, ly=400, anchor='start')
    b += arrow('M780,315 H800 V160 H818', label='ON CONFLICT', lx=804, ly=280, anchor='start', col=GR)
    b += arrow('M780,345 H818')
    b += arrow('M1000,150 H1025 V238 H1048', label='historique, comparaison', lx=1028, ly=145, anchor='start')
    b += arrow('M1000,377 H1025 V262 H1048', label='situation actuelle', lx=1028, ly=395, anchor='start')
    b += f"<line x1='20' y1='505' x2='55' y2='505' stroke='{GR}' stroke-width='1.5' marker-end='url(#a)'/><text x='62' y='509' font-size='11' fill='{GR}'>données valides</text>"
    b += f"<line x1='180' y1='505' x2='215' y2='505' stroke='{RED}' stroke-width='1.5' stroke-dasharray='6 4' marker-end='url(#r)'/><text x='222' y='509' font-size='11' fill='{GR}'>rejets</text>"
    save('architecture', svg(1235, 520, b))

# ------------------------------------------------------------------ MCD
def entity(x, y, w, name, ident, attrs):
    h = 34 + 20 * (1 + len(attrs)) + 6
    s = f"<rect x='{x}' y='{y}' width='{w}' height='{h}' rx='6' fill='white' stroke='{OR}' stroke-width='1.6'/>"
    s += f"<path d='M{x},{y+28} V{y+6} a6,6 0 0 1 6,-6 H{x+w-6} a6,6 0 0 1 6,6 V{y+28} z' fill='{OR}'/>"
    s += f"<text x='{x+w/2}' y='{y+19}' text-anchor='middle' font-weight='700' fill='white'>{name}</text>"
    s += f"<text x='{x+12}' y='{y+50}' font-weight='700' text-decoration='underline' fill='{TX}'>{ident}</text>"
    for i, a in enumerate(attrs):
        s += f"<text x='{x+12}' y='{y+70+20*i}' fill='{TX}'>{a}</text>"
    return s, h

def assoc(cx, cy, name, rx=58):
    return (f"<ellipse cx='{cx}' cy='{cy}' rx='{rx}' ry='22' fill='{ORC}' stroke='{OR}' stroke-width='1.5'/>"
            f"<text x='{cx}' y='{cy+4}' text-anchor='middle' font-weight='700' font-size='12' fill='{ORF}'>{name}</text>")

def card(x, y, t, anchor='middle'):
    return f"<text x='{x}' y='{y}' text-anchor='{anchor}' font-weight='700' font-size='12' fill='{TX}'>{t}</text>"

def line(d):
    return f"<path d='{d}' fill='none' stroke='{TX}' stroke-width='1.3'/>"

def mcd():
    b = ''
    b += line('M480,105 H740') + line('M380,160 V295 H740')
    e, _ = entity(280, 40, 200, 'STATION', 'station_id', ['nom', 'latitude', 'longitude']); b += e
    e, _ = entity(740, 20, 240, 'MESURE', 'observed_at, source', ['temperature_c', 'humidity_pct', 'wind_speed_kmh', 'ingested_at']); b += e
    e, _ = entity(740, 225, 240, 'REJET', 'reject_id', ['reason, observed_at', 'payload, payload_hash', 'rejected_at']); b += e
    b += assoc(610, 105, 'MESURER', 58) + assoc(560, 295, 'CONCERNER', 64)
    b += card(490, 97, '0,n', 'start') + card(732, 97, '1,1 (R)', 'end')
    b += card(390, 185, '0,n', 'start') + card(732, 287, '0,1', 'end')
    for i, t in enumerate(['(R) : identifiant relatif.', 'Une mesure est identifiée', 'par sa station, son', 'horodatage et sa source', '(D-15).']):
        b += f"<text x='20' y='{60+18*i}' font-size='11.5' fill='{GR}'>{t}</text>"
    save('mcd', svg(1000, 375, b))

# ------------------------------------------------------------------ MLD
def table(x, y, w, name, cols):
    h = 30 + 22 * len(cols) + 6
    s = f"<rect x='{x}' y='{y}' width='{w}' height='{h}' rx='6' fill='white' stroke='{OR}' stroke-width='1.6'/>"
    s += f"<path d='M{x},{y+28} V{y+6} a6,6 0 0 1 6,-6 H{x+w-6} a6,6 0 0 1 6,6 V{y+28} z' fill='{OR}'/>"
    s += f"<text x='{x+w/2}' y='{y+19}' text-anchor='middle' font-weight='700' fill='white'>{name}</text>"
    pos = {}
    for i, (key, c, t) in enumerate(cols):
        yy = y + 48 + 22 * i
        if i % 2: s += f"<rect x='{x+1}' y='{yy-15}' width='{w-2}' height='22' fill='{GC}'/>"
        col = ORF if key else TX
        s += f"<text x='{x+10}' y='{yy}' font-size='10' font-weight='700' fill='{col}'>{key}</text>"
        s += f"<text x='{x+44}' y='{yy}' font-size='12' fill='{TX}' {'font-weight=\"700\"' if 'PK' in key else ''}>{c}</text>"
        s += f"<text x='{x+w-10}' y='{yy}' text-anchor='end' font-size='10.5' fill='{GR}'>{t}</text>"
        pos[c] = yy - 4
    return s, pos, h

def mld():
    b = ''
    s, ps, _ = table(20, 20, 260, 'stations', [('PK', 'station_id', 'TEXT'), ('', 'name', 'TEXT'), ('', 'latitude', 'DOUBLE'), ('', 'longitude', 'DOUBLE')]); b += s
    s, pm, _ = table(370, 20, 290, 'measurements', [('PK FK', 'station_id', 'TEXT'), ('PK', 'observed_at', 'TIMESTAMPTZ'), ('PK', 'source', 'TEXT'), ('', 'temperature_c', 'NUMERIC(5,2)'), ('', 'humidity_pct', 'NUMERIC(5,2)'), ('', 'wind_speed_kmh', 'NUMERIC(5,1)'), ('', 'ingested_at', 'TIMESTAMPTZ')]); b += s
    s, pr, _ = table(720, 20, 260, 'rejects', [('PK', 'reject_id', 'BIGSERIAL'), ('', 'station_id', 'TEXT'), ('', 'observed_at', 'TIMESTAMPTZ'), ('', 'reason', 'TEXT'), ('', 'payload', 'JSONB'), ('UQ', 'payload_hash', 'TEXT'), ('', 'rejected_at', 'TIMESTAMPTZ')]); b += s
    y = ps['station_id']
    b += f"<path d='M368,{pm['station_id']} H282' fill='none' stroke='{OR}' stroke-width='1.5' marker-end='url(#o)'/>"
    b += f"<text x='325' y='{y-8}' text-anchor='middle' font-size='10.5' fill='{GR}'>n — 1</text>"
    b += f"<text x='720' y='225' font-size='10.5' fill='{GR}'>Rejets du traitement par lots (D-14).</text><text x='720' y='241' font-size='10.5' fill='{GR}'>station_id sans clé étrangère : une</text><text x='720' y='257' font-size='10.5' fill='{GR}'>ville inconnue doit pouvoir être rejetée.</text>"
    b += f"<text x='20' y='175' font-size='11' fill='{GR}'>PK : clé primaire · FK : clé étrangère</text><text x='20' y='193' font-size='11' fill='{GR}'>UQ : unique (payload_hash, reason)</text>"
    b += f"<text x='20' y='211' font-size='11' fill='{GR}'>source : archive | current</text>"
    save('mld', svg(1000, 275, b))

# ------------------------------------------------------------------ séquence
def sequence():
    actors = ['Producteur', 'Kafka', 'Consommateur', 'PostgreSQL', 'Redis', 'Streamlit']
    xs = [90 + i * 165 for i in range(6)]
    halo = "style='paint-order:stroke' stroke='white' stroke-width='4' stroke-linejoin='round'"
    msgs = [
        (0, 0, 'Lecture : API actuelle (live) ou fichier de rejeu (replay)', 'self'),
        (0, 1, 'meteo.measurements, clé = station_id', 'm'),
        (2, 1, 'poll() : un message à la fois', 'm'),
        (1, 2, 'message', 'ret'),
        (2, 2, 'Décodage et validation', 'self'),
        (2, 1, 'invalide → meteo.rejects, publication confirmée', 'red'),
        (2, 3, 'INSERT … ON CONFLICT, transaction confirmée', 'm'),
        (2, 3, 'Indicateurs relus (1 requête, verrou)', 'm'),
        (2, 4, 'Lua atomique : dernière mesure, compteurs', 'm'),
        (2, 1, "commit synchrone de l'offset du message", 'o'),
        (5, 4, 'Lecture toutes les 5 s', 'm'),
    ]
    ys, y = [], 105
    for a, c, t, k in msgs:
        ys.append(y); y += 50 if k == 'self' else 42
    H = y + 10
    b = ''
    for x, a in zip(xs, actors):
        b += f"<line x1='{x}' y1='58' x2='{x}' y2='{H-10}' stroke='{BD}' stroke-width='1.3' stroke-dasharray='5 4'/>"
        b += box(x - 65, 15, 130, 40, a, stroke=OR, fs=12.5)
    xb = xs[2]
    b += f"<rect x='{xb-7}' y='{ys[2]-12}' width='14' height='{ys[9]-ys[2]+24}' fill='{ORC}' stroke='{OR}' stroke-width='1.2'/>"
    for n, ((a, c, t, k), y) in enumerate(zip(msgs, ys), 1):
        xa, xc = xs[a], xs[c]
        lab = f"{n}. {t}"
        off = 7 if a == 2 and 2 <= n - 1 <= 9 else 0
        if k == 'self':
            x0 = xa + off
            b += f"<path d='M{x0},{y} h36 v22 h-34' fill='none' stroke='{GR}' stroke-width='1.4' marker-end='url(#a)'/>"
            b += f"<text x='{x0+46}' y='{y+15}' font-size='11.5' fill='{TX}' {halo}>{lab}</text>"
            continue
        red = k == 'red'
        col = RED if red else (OR if k == 'o' else GR)
        m = 'r' if red else ('o' if k == 'o' else 'a')
        dash = " stroke-dasharray='6 4'" if red or k == 'ret' else ''
        right = xc > xa
        x1 = xa + (off if right else -off)
        endoff = 9 if c == 2 and 3 <= n <= 10 else 2
        x2 = xc - endoff if right else xc + endoff
        b += f"<line x1='{x1}' y1='{y}' x2='{x2}' y2='{y}' stroke='{col}' stroke-width='1.5'{dash} marker-end='url(#{m})'/>"
        tcol = RED if red else TX
        if right:
            b += f"<text x='{x1+10}' y='{y-7}' font-size='11.5' fill='{tcol}' {halo}>{lab}</text>"
        else:
            b += f"<text x='{x1-10}' y='{y-7}' text-anchor='end' font-size='11.5' fill='{tcol}' {halo}>{lab}</text>"
    save('sequence-flux', svg(xs[-1] + 90, H, b))


# ------------------------------------------------------------------ flux de traitement
def diamond(cx, cy, w, h, text):
    return (f"<path d='M{cx},{cy-h/2} L{cx+w/2},{cy} L{cx},{cy+h/2} L{cx-w/2},{cy} z' fill='{ORC}' stroke='{OR}' stroke-width='1.6'/>"
            f"<text x='{cx}' y='{cy+5}' text-anchor='middle' font-weight='700' font-size='14' fill='{ORF}'>{text}</text>")

def step(x, y, w, h, n, title, sub=None, stroke=OR):
    s = f"<rect x='{x}' y='{y}' width='{w}' height='{h}' rx='8' fill='white' stroke='{stroke}' stroke-width='1.6'/>"
    s += f"<circle cx='{x+22}' cy='{y+h/2}' r='12' fill='{stroke}'/><text x='{x+22}' y='{y+h/2+5}' text-anchor='middle' font-size='13' font-weight='700' fill='white'>{n}</text>"
    ty = y + h / 2 + (-3 if sub else 5)
    s += f"<text x='{x+44}' y='{ty}' font-size='15' font-weight='700' fill='{TX}'>{title}</text>"
    if sub:
        s += f"<text x='{x+44}' y='{ty+18}' font-size='12.5' fill='{GR}'>{sub}</text>"
    return s

def flux_batch():
    b = ''
    X, W = 40, 400
    b += step(X, 20, W, 56, 1, 'Calculer la période à charger', 'après le dernier horodatage archive de la ville')
    b += step(X, 110, W, 56, 2, 'Appeler l’API Archive', 'ou lire le fichier de rejeu (mode hors ligne)')
    b += step(X, 200, W, 56, 3, 'Écrire la réponse brute', 'data/raw/…jsonl, telle quelle')
    b += step(X, 290, W, 56, 4, 'Nettoyer et valider', 'UTC ISO 8601, unités, bornes, doublons')
    b += step(X, 380, W, 56, 5, 'Transaction PostgreSQL', 'INSERT … ON CONFLICT (mesures, rejets)')
    b += step(X, 470, W, 56, 6, 'Détecter les heures manquantes', 'heures attendues de J−30 à J−5 sans mesure')
    b += diamond(X + W / 2, 590, 190, 72, 'Trous ?')
    b += box(X + 120, 665, 160, 44, 'Fin', 'heures absentes journalisées', stroke=TX, fs=14)
    b += box(530, 290, 200, 56, 'Table rejects', 'donnée + raison', stroke=RED, fs=14)
    b += box(530, 555, 200, 70, 'Plages à redemander', 'une fois par lancement', stroke=OR, fs=14)
    for y in (76, 166, 256, 346, 436):
        b += arrow(f'M{X+W/2},{y} V{y+32}')
    b += arrow(f'M{X+W/2},526 V552')
    b += arrow(f'M{X+W/2},626 V663', label='non', lx=X + W / 2 + 10, ly=650, anchor='start')
    b += arrow(f'M{X+W/2+95},590 H528', label='oui', lx=X + W / 2 + 120, ly=582, anchor='start')
    b += arrow('M730,590 H748 V138 H442', label='retour à l’étape 2', lx=740, ly=128, anchor='end')
    b += arrow(f'M{X+W},318 H528', red=True, label='invalide', lx=485, ly=310)
    save('flux-batch', svg(760, 720, b))

def flux_stream():
    b = ''
    X, W = 70, 380
    M = X + W / 2
    b += box(X, 20, W, 56, 'Producteur', 'live : API actuelle · replay : fichier · test', stroke=TX, fs=15)
    b += box(X, 110, W, 50, 'meteo.measurements', 'clé = station_id, 3 partitions', stroke=GR, fs=15)
    b += step(X, 195, W, 56, 1, 'Lire un message', 'poll(), offset non validé')
    b += step(X, 285, W, 56, 2, 'Décoder et valider', 'contrat schema_version 1')
    b += step(X, 375, W, 56, 3, 'Transaction PostgreSQL', 'ON CONFLICT (station, heure, source)')
    b += step(X, 465, W, 56, 4, 'Mettre à jour Redis', 'indicateurs relus dans PostgreSQL, script Lua')
    b += step(X, 555, W, 56, 5, 'Valider l’offset', 'commit synchrone, après l’écriture', stroke=ORF)
    b += box(540, 285, 190, 56, 'meteo.rejects', 'message + raison', stroke=RED, fs=14)
    b += box(540, 420, 190, 76, 'Arrêt sans commit', 'après réessais bornés', stroke=RED, fs=14)
    b += arrow(f'M{M},76 V108') + arrow(f'M{M},160 V193')
    for y in (251, 341, 431, 521):
        b += arrow(f'M{M},{y} V{y+32}')
    b += arrow(f'M{X+W},313 H538', red=True, label='invalide', lx=495, ly=305)
    b += arrow(f'M{X+W},403 H505 V440 H538', red=True, label='échec', lx=478, ly=396)
    b += arrow(f'M{X+W},493 H505 V476 H538', red=True)
    b += arrow(f'M{X},583 H40 V223 H{X-2}', label='message suivant', lx=4, ly=188, anchor='start')
    b += arrow('M635,496 V540 H748 V223 H452', red=True, label='relance Docker : message relu depuis l’offset validé', lx=740, ly=558, anchor='end')
    save('flux-stream', svg(760, 630, b))

if __name__ == '__main__':
    logo(); architecture(); mcd(); mld(); sequence(); flux_batch(); flux_stream()
