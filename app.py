"""STILLMORE: same-origin WSGI API, Telegram auth, private coach/client data."""
import os, json, hmac, hashlib, secrets, time, re, uuid, sqlite3, threading, math, gzip, unicodedata
from zoneinfo import ZoneInfo
from urllib.request import Request, urlopen
from datetime import datetime, date, timezone, timedelta
from urllib.parse import parse_qsl, urlparse
from pathlib import Path
from contextlib import contextmanager

DEV = os.getenv('FIT_DEV') == '1'
TOKEN = os.getenv('TELEGRAM_BOT_TOKEN','')
SECRET = os.getenv('SESSION_SECRET','') or (secrets.token_hex(32) if DEV else '')
DSN = os.getenv('DATABASE_URL','')
COACHES = {x.strip() for x in os.getenv('COACH_TELEGRAM_IDS','').split(',') if x.strip()}
OWNERS = {x.strip() for x in os.getenv('OWNER_TELEGRAM_IDS',os.getenv('COACH_TELEGRAM_IDS','').split(',')[0]).split(',') if x.strip()}
if DEV: OWNERS.add('9001')
TZ = ZoneInfo('Asia/Tbilisi')
ROOT = Path(__file__).resolve().parent
if not DEV and (not TOKEN or len(SECRET)<32 or not DSN or not COACHES):
    raise RuntimeError('Set TELEGRAM_BOT_TOKEN, SESSION_SECRET (32+ chars), DATABASE_URL and COACH_TELEGRAM_IDS')
if DSN:
    import psycopg
    from psycopg.rows import dict_row

SCHEMA = [
'''CREATE TABLE IF NOT EXISTS fc_coach_access (id TEXT PRIMARY KEY, name TEXT NOT NULL, enabled INTEGER NOT NULL, created TEXT NOT NULL)''',

'''CREATE TABLE IF NOT EXISTS fc_users (id TEXT PRIMARY KEY, name TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('coach','client')), coach_id TEXT REFERENCES fc_users(id))''',
'''CREATE TABLE IF NOT EXISTS fc_invites (code TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), label TEXT NOT NULL, expires BIGINT NOT NULL, used_by TEXT REFERENCES fc_users(id))''',
'''CREATE TABLE IF NOT EXISTS fc_workouts (id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES fc_users(id), day TEXT NOT NULL, title TEXT NOT NULL, notes TEXT NOT NULL, status TEXT NOT NULL, rating INTEGER, feedback TEXT NOT NULL, UNIQUE(client_id,day))''',
'''CREATE TABLE IF NOT EXISTS fc_exercises (id TEXT PRIMARY KEY, workout_id TEXT NOT NULL REFERENCES fc_workouts(id) ON DELETE CASCADE, position INTEGER NOT NULL, name TEXT NOT NULL, sets INTEGER NOT NULL, reps TEXT NOT NULL, weight TEXT NOT NULL, video TEXT NOT NULL, notes TEXT NOT NULL, results TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_messages (id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES fc_users(id), sender_id TEXT NOT NULL REFERENCES fc_users(id), day TEXT NOT NULL, body TEXT NOT NULL, created TEXT NOT NULL, read_at TEXT)''',
'''CREATE TABLE IF NOT EXISTS fc_invite_attempts (user_id TEXT PRIMARY KEY REFERENCES fc_users(id), window_start BIGINT NOT NULL, attempts INTEGER NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_library (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), name TEXT NOT NULL, category TEXT NOT NULL, equipment TEXT NOT NULL, video TEXT NOT NULL, notes TEXT NOT NULL, sets INTEGER NOT NULL, reps TEXT NOT NULL, rest_seconds INTEGER NOT NULL, favorite INTEGER NOT NULL DEFAULT 0, archived INTEGER NOT NULL DEFAULT 0)''',
'''CREATE TABLE IF NOT EXISTS fc_templates (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), title TEXT NOT NULL, notes TEXT NOT NULL, exercises TEXT NOT NULL, created TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_week_templates (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), title TEXT NOT NULL, days_json TEXT NOT NULL, created TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_gym_sessions (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), day TEXT NOT NULL, start_min INTEGER NOT NULL, duration INTEGER NOT NULL, title TEXT NOT NULL, notes TEXT NOT NULL, status TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_gym_members (session_id TEXT NOT NULL REFERENCES fc_gym_sessions(id) ON DELETE CASCADE, client_id TEXT NOT NULL REFERENCES fc_users(id), workout_id TEXT UNIQUE REFERENCES fc_workouts(id) ON DELETE SET NULL, PRIMARY KEY(session_id,client_id))''',
'''CREATE TABLE IF NOT EXISTS fc_gym_link_invites (code TEXT PRIMARY KEY REFERENCES fc_invites(code) ON DELETE CASCADE, client_id TEXT NOT NULL REFERENCES fc_users(id))''',
'''CREATE TABLE IF NOT EXISTS fc_gym_aliases (telegram_id TEXT PRIMARY KEY REFERENCES fc_users(id), client_id TEXT UNIQUE NOT NULL REFERENCES fc_users(id))''',
'''CREATE TABLE IF NOT EXISTS fc_gym_passes (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), client_id TEXT NOT NULL REFERENCES fc_users(id), price_tetri INTEGER NOT NULL CONSTRAINT fc_gym_passes_price_100_500_check CHECK(price_tetri>=10000 AND price_tetri<=50000), paid_at TEXT NOT NULL, session_count INTEGER NOT NULL DEFAULT 10 CHECK(session_count BETWEEN 8 AND 15))''',
'''CREATE TABLE IF NOT EXISTS fc_gym_visits (session_id TEXT NOT NULL REFERENCES fc_gym_sessions(id), client_id TEXT NOT NULL REFERENCES fc_users(id), pass_id TEXT REFERENCES fc_gym_passes(id), attended INTEGER NOT NULL CHECK(attended IN (0,1)), recorded_at TEXT NOT NULL, PRIMARY KEY(session_id,client_id))''',
'''CREATE TABLE IF NOT EXISTS fc_measurements (id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES fc_users(id), author_id TEXT NOT NULL REFERENCES fc_users(id), day TEXT NOT NULL, values_json TEXT NOT NULL, created TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_language_prefs (user_id TEXT PRIMARY KEY REFERENCES fc_users(id), language TEXT NOT NULL CHECK(language IN ('ru','en','ka','uk')))''',
'''CREATE TABLE IF NOT EXISTS fc_notice_prefs (user_id TEXT PRIMARY KEY REFERENCES fc_users(id), enabled INTEGER NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_notice_outbox (id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES fc_users(id), body TEXT NOT NULL, status TEXT NOT NULL, tries INTEGER NOT NULL DEFAULT 0, due BIGINT NOT NULL, created TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_client_profiles (client_id TEXT PRIMARY KEY REFERENCES fc_users(id), display_name TEXT NOT NULL DEFAULT '', notes TEXT NOT NULL DEFAULT '', archived INTEGER NOT NULL DEFAULT 0)''',
'''CREATE TABLE IF NOT EXISTS fc_coach_hours (coach_id TEXT PRIMARY KEY REFERENCES fc_users(id), hours_json TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_gym_groups (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), name TEXT NOT NULL, members_json TEXT NOT NULL, created TEXT NOT NULL)''',
'''CREATE INDEX IF NOT EXISTS fc_gym_groups_coach ON fc_gym_groups(coach_id,name)''',
'''CREATE INDEX IF NOT EXISTS fc_notice_due ON fc_notice_outbox(status,due)''',
'''CREATE INDEX IF NOT EXISTS fc_measure_client ON fc_measurements(client_id,day)''',
'''CREATE INDEX IF NOT EXISTS fc_gym_pass_client ON fc_gym_passes(coach_id,client_id,paid_at)''',
'''CREATE INDEX IF NOT EXISTS fc_gym_visit_pass ON fc_gym_visits(pass_id)''',
'''CREATE INDEX IF NOT EXISTS fc_gym_visit_client ON fc_gym_visits(client_id,recorded_at)''',
'''CREATE INDEX IF NOT EXISTS fc_gym_coach_day ON fc_gym_sessions(coach_id,day)''',
'''CREATE INDEX IF NOT EXISTS fc_templates_coach ON fc_templates(coach_id,created)''',
'''CREATE INDEX IF NOT EXISTS fc_week_templates_coach ON fc_week_templates(coach_id,created)''',
'''CREATE INDEX IF NOT EXISTS fc_library_coach ON fc_library(coach_id, archived, name)''',
'''CREATE INDEX IF NOT EXISTS fc_messages_client ON fc_messages(client_id, created)''',
'''CREATE INDEX IF NOT EXISTS fc_users_coach ON fc_users(coach_id)''',
'''CREATE INDEX IF NOT EXISTS fc_gym_members_client ON fc_gym_members(client_id,session_id)''',
'''CREATE INDEX IF NOT EXISTS fc_messages_unread ON fc_messages(client_id, sender_id) WHERE read_at IS NULL''',
'''CREATE INDEX IF NOT EXISTS fc_workouts_day_status ON fc_workouts(day,status)''',
'''CREATE INDEX IF NOT EXISTS fc_gym_reminders ON fc_gym_sessions(day,status,start_min)''',
'''CREATE INDEX IF NOT EXISTS fc_exercises_workout ON fc_exercises(workout_id,position)''',
]
@contextmanager
def db():
    if DSN:
        conn=psycopg.connect(DSN, row_factory=dict_row, connect_timeout=8)
    else:
        conn=sqlite3.connect(os.getenv('FIT_SQLITE',str(ROOT/'dev.sqlite3')), timeout=10)
        conn.row_factory=sqlite3.Row
        conn.execute('PRAGMA foreign_keys=ON')
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback(); raise
    finally: conn.close()
def q(c,s,p=()): return c.execute(s.replace('?', '%s') if DSN else s,p)
def one(c,s,p=()):
    r=q(c,s,p).fetchone(); return dict(r) if r else None
def allrows(c,s,p=()): return [dict(x) for x in q(c,s,p).fetchall()]
def group_kind(ids): return 'pair' if len(ids)==2 else 'trio'
def group_number(name,kind):
    m=re.fullmatch(kind+r':([1-9][0-9]*)',name)
    return int(m.group(1)) if m else None

def normalize_group_names(c):
    # Preserve existing automatic numbers; convert old custom names in creation order.
    rows=allrows(c,'SELECT * FROM fc_gym_groups ORDER BY coach_id,created,id')
    used={}; pending=[]
    for r in rows:
        kind=group_kind(json.loads(r['members_json'])); key=(r['coach_id'],kind)
        nums=used.setdefault(key,set()); n=group_number(r['name'],kind)
        if n is not None and n not in nums: nums.add(n)
        else: pending.append((r,kind,nums))
    for r,kind,nums in pending:
        n=max(nums,default=0)+1; nums.add(n)
        q(c,'UPDATE fc_gym_groups SET name=? WHERE id=?',(f'{kind}:{n}',r['id']))

def init():
    with db() as c:
        # Correct the old price constraint without changing recorded payments or visits.
        old_sqlite = not DSN and one(c,"SELECT sql FROM sqlite_master WHERE type='table' AND name='fc_gym_passes'")
        needs_sqlite_migration = bool(old_sqlite and 'session_count' not in old_sqlite['sql'])
        if needs_sqlite_migration:
            q(c,'PRAGMA foreign_keys=OFF')
            q(c,'BEGIN IMMEDIATE')
        for s in SCHEMA: q(c,s)
        if DSN:
            q(c,'ALTER TABLE fc_gym_passes DROP CONSTRAINT IF EXISTS fc_gym_passes_price_tetri_check')
            q(c,'ALTER TABLE fc_gym_passes DROP CONSTRAINT IF EXISTS fc_gym_passes_price_300_500_check')
            q(c,'ALTER TABLE fc_gym_passes ADD COLUMN IF NOT EXISTS session_count INTEGER NOT NULL DEFAULT 10 CHECK(session_count BETWEEN 8 AND 15)')
            if not one(c,"SELECT conname FROM pg_constraint WHERE conrelid='fc_gym_passes'::regclass AND conname='fc_gym_passes_price_100_500_check'"):
                q(c,'ALTER TABLE fc_gym_passes ADD CONSTRAINT fc_gym_passes_price_100_500_check CHECK(price_tetri>=10000 AND price_tetri<=50000)')
        elif needs_sqlite_migration:
            ddl=next(s for s in SCHEMA if s.startswith('CREATE TABLE IF NOT EXISTS fc_gym_passes '))
            q(c,ddl.replace('IF NOT EXISTS fc_gym_passes ', 'fc_gym_passes_migrated ',1))
            q(c,'INSERT INTO fc_gym_passes_migrated(id,coach_id,client_id,price_tetri,paid_at) SELECT id,coach_id,client_id,price_tetri,paid_at FROM fc_gym_passes')
            q(c,'DROP TABLE fc_gym_passes')
            q(c,'ALTER TABLE fc_gym_passes_migrated RENAME TO fc_gym_passes')
            q(c,'CREATE INDEX IF NOT EXISTS fc_gym_pass_client ON fc_gym_passes(coach_id,client_id,paid_at)')
            if q(c,'PRAGMA foreign_key_check').fetchone(): raise RuntimeError('Membership migration foreign key check failed')
        # Additive migration: existing exercises, results and invites are retained.
        for col, spec in [('set_plan',"TEXT NOT NULL DEFAULT '[]'"),('library_id','TEXT REFERENCES fc_library(id)'),('rest_seconds','INTEGER NOT NULL DEFAULT 90'),('client_comment',"TEXT NOT NULL DEFAULT ''"),('coach_reply',"TEXT NOT NULL DEFAULT ''")]:
            if DSN:
                q(c,f'ALTER TABLE fc_exercises ADD COLUMN IF NOT EXISTS {col} {spec}')
            elif col not in {r['name'] for r in allrows(c,'PRAGMA table_info(fc_exercises)')}:
                q(c,f'ALTER TABLE fc_exercises ADD COLUMN {col} {spec}')
        # Existing clients keep access; migration is additive and repeatable.
        if DSN:
            q(c,'ALTER TABLE fc_client_profiles ADD COLUMN IF NOT EXISTS workouts_locked INTEGER NOT NULL DEFAULT 0 CHECK(workouts_locked IN (0,1))')
        elif 'workouts_locked' not in {r['name'] for r in allrows(c,'PRAGMA table_info(fc_client_profiles)')}:
            q(c,'ALTER TABLE fc_client_profiles ADD COLUMN workouts_locked INTEGER NOT NULL DEFAULT 0 CHECK(workouts_locked IN (0,1))')
        q(c,'CREATE INDEX IF NOT EXISTS fc_exercises_library ON fc_exercises(library_id,workout_id)')
        if DSN:
            # The API uses the table owner. Do not expose fitness data to Supabase anon/authenticated roles.
            for table in ('fc_users','fc_invites','fc_workouts','fc_exercises','fc_messages','fc_invite_attempts','fc_library','fc_templates','fc_week_templates','fc_gym_sessions','fc_gym_members','fc_gym_link_invites','fc_gym_aliases','fc_gym_passes','fc_gym_visits','fc_coach_access','fc_measurements','fc_notice_prefs','fc_notice_outbox','fc_client_profiles','fc_coach_hours','fc_language_prefs','fc_gym_groups'):
                q(c, f'ALTER TABLE {table} ENABLE ROW LEVEL SECURITY')
                q(c, f'REVOKE ALL ON TABLE {table} FROM PUBLIC')
                for role in ('anon','authenticated'):
                    if one(c,'SELECT rolname FROM pg_roles WHERE rolname=?',(role,)):
                        q(c, f'REVOKE ALL ON TABLE {table} FROM {role}')
        normalize_group_names(c)
init()

class APIError(Exception):
    def __init__(self,msg,status=400): self.msg=msg; self.status=status

def check(ok,msg='Недостаточно прав',status=403):
    if not ok: raise APIError(msg,status)
def clean(v,n=200): return str(v or '').strip()[:n]
def required(v,n=200):
    s=clean(v,n); check(bool(s),'Заполните обязательное поле',400); return s
def dayval(v):
    try: return date.fromisoformat(str(v)).isoformat()
    except (ValueError,TypeError): raise APIError('Некорректная дата')
def monthval(v):
    s=str(v or ''); check(bool(re.fullmatch(r'\d{4}-\d{2}',s)),'Некорректный месяц',400); dayval(s+'-01'); return s
def uid(): return uuid.uuid4().hex
def now(): return datetime.now(timezone.utc).isoformat(timespec='microseconds')
def sign(s): return hmac.new(SECRET.encode(),s.encode(),hashlib.sha256).hexdigest()
def session(user):
    p=f'{user}.{int(time.time())+86400}'; return p+'.'+sign(p)
def verify_session(s):
    try:
        u,exp,mac=s.split('.'); check(bool(re.fullmatch(r'[0-9]{1,20}',u) and re.fullmatch(r'[0-9]{1,12}',exp) and re.fullmatch(r'[0-9a-f]{64}',mac)) and hmac.compare_digest(mac,sign(u+'.'+exp)) and int(exp)>time.time(),'Сессия истекла, откройте приложение заново',401); return u
    except (ValueError,AttributeError): raise APIError('Войдите через Telegram',401)
def telegram(raw):
    check(isinstance(raw,str) and len(raw)<16000,'Некорректные данные Telegram',401)
    pairs=parse_qsl(raw,keep_blank_values=True); d=dict(pairs)
    check(len(d)==len(pairs),'Некорректные данные Telegram',401)
    mac=d.pop('hash',''); data='\n'.join(f'{k}={v}' for k,v in sorted(d.items()))
    key=hmac.new(b'WebAppData',TOKEN.encode(),hashlib.sha256).digest()
    check(bool(re.fullmatch(r'[0-9a-f]{64}',mac)) and hmac.compare_digest(mac,hmac.new(key,data.encode(),hashlib.sha256).hexdigest()),'Не удалось проверить Telegram',401)
    try:
        t=int(d['auth_date']); u=json.loads(d['user']); ident=str(int(u['id'])); name=clean(' '.join([u.get('first_name',''),u.get('last_name','')]),80)
    except (ValueError,KeyError,TypeError): raise APIError('Некорректный профиль Telegram',401)
    check(-60<=time.time()-t<=3600,'Откройте Mini App заново в Telegram',401)
    return ident,name or 'Пользователь'
def coach_allowed(c,ident):
    if ident in OWNERS:return True
    r=one(c,'SELECT enabled FROM fc_coach_access WHERE id=?',(ident,))
    return bool(r['enabled']) if r else ident in COACHES

def user_for(c,ident,name):
    alias=one(c,'SELECT client_id FROM fc_gym_aliases WHERE telegram_id=?',(ident,))
    if alias:return one(c,'SELECT * FROM fc_users WHERE id=?',(alias['client_id'],))
    u=one(c,'SELECT * FROM fc_users WHERE id=?',(ident,))
    if not u:
        role='coach' if coach_allowed(c,ident) else 'client'
        q(c,'INSERT INTO fc_users(id,name,role) VALUES(?,?,?) ON CONFLICT(id) DO NOTHING',(ident,name,role))
    q(c,'UPDATE fc_users SET name=? WHERE id=?',(name,ident))
    u=one(c,'SELECT * FROM fc_users WHERE id=?',(ident,))
    if u['role']=='coach': check(coach_allowed(c,ident),'Доступ тренера отключён')
    return u
def target(c,u,p):
    if u['role']=='coach':
        client=one(c,"SELECT * FROM fc_users WHERE id=? AND role='client' AND coach_id=?",(clean(p.get('client_id'),40),u['id']))
    else: client=u if u['coach_id'] else None
    check(client,'Сначала выберите клиента или подключите тренера'); return client

def workouts_locked(c,cid):
    r=one(c,'SELECT workouts_locked FROM fc_client_profiles WHERE client_id=?',(cid,))
    return bool(r and r['workouts_locked'])

WORKOUT_LOCK_ERROR='Доступ к тренировкам временно закрыт тренером.'

def workout(c,client,ident):
    w=one(c,'SELECT * FROM fc_workouts WHERE id=? AND client_id=?',(clean(ident,40),client['id'])); check(w,'Тренировка не найдена',404); return w

def encode_plan(rows, count, omit_weight=False):
    check(isinstance(rows,list) and (not rows or len(rows)==count),'Некорректные подходы',400)
    plan=[]
    for row in rows:
        check(isinstance(row,dict),'Некорректные подходы',400)
        weight,reps=row.get('weight',''),row.get('reps')
        check(isinstance(weight,str) and len(weight)<=40 and isinstance(reps,str) and 0<len(reps.strip())<=40,'Некорректные подходы',400)
        plan.append({'weight':'' if omit_weight else weight.strip(),'reps':reps.strip()})
    return json.dumps(plan,ensure_ascii=False)

def pack(c,w):
    if not w:return None
    ex=allrows(c,'SELECT * FROM fc_exercises WHERE workout_id=? ORDER BY position,id',(w['id'],))
    for e in ex:
        e['set_plan']=json.loads(e['set_plan'])
        e['results']=json.loads(e['results'])
    return {**w,'exercises':ex}

def comparison_identity(e):
    # Library identity is authoritative. Manual exercises only match other manual
    # exercises of the same normalized name, never a guessed similar movement.
    if e['library_id']:return ('library',e['library_id'])
    name=' '.join(unicodedata.normalize('NFC',e['name']).casefold().split())
    return ('name',name) if name else None

def comparison_value(v):
    # Legacy numeric 0 is a valid recorded weight, not an empty field.
    return str(v).strip()[:30] if isinstance(v,(str,int,float)) and not isinstance(v,bool) else ''

def comparison_sets(raw):
    try:rows=json.loads(raw)
    except (ValueError,TypeError):return []
    if not isinstance(rows,list):return []
    return [{'number':i+1,'weight':comparison_value(r.get('weight')),'reps':comparison_value(r.get('reps'))}
            for i,r in enumerate(rows[:30]) if isinstance(r,dict) and r.get('done') is True]

def previous_results(c,w):
    """Last earlier recorded occurrence, per exercise, for this workout's client.
    Never copies targets/results or returns comments. Ambiguous duplicate movements
    on either day are not guessed. Page history to avoid fetching excessive data.
    """
    if not w or w['status']=='rest':return []
    current=allrows(c,'SELECT id,library_id,name FROM fc_exercises WHERE workout_id=? ORDER BY position,id',(w['id'],))
    identities={}
    for e in current:
        key=comparison_identity(e)
        if key:identities.setdefault(key,[]).append(e['id'])
    remaining={key:ids[0] for key,ids in identities.items() if len(ids)==1}
    if not remaining:return []
    # The client/day and exercise/workout indexes already exist. Filter library
    # IDs when practicable; manual names are matched in Python for Unicode parity.
    library_ids=sorted(key[1] for key in remaining if key[0]=='library')
    has_manual=any(k[0]=='name' for k in remaining)
    filt='';fargs=()
    if len(library_ids)<=300:
        terms=[]
        if library_ids:
            terms.append('e.library_id IN ('+','.join('?' for _ in library_ids)+')')
            fargs=tuple(library_ids)
        if has_manual:terms.append('e.library_id IS NULL')
        filt=' AND ('+' OR '.join(terms)+')'
    sql="""SELECT w.day,e.id,e.library_id,e.name,e.results FROM fc_workouts w
        JOIN fc_exercises e ON e.workout_id=w.id
        WHERE w.client_id=? AND w.day<? AND w.status<>'rest'
        AND e.results NOT IN ('[]','')"""+filt
    result=[];group_day=None;group={};cursor=None
    def finish_group():
        for key,records in group.items():
            target_id=remaining.pop(key,None)
            if target_id and len(records)==1:
                result.append({'id':target_id,'day':group_day,'match':key[0],'sets':records[0]})
    while remaining:
        extra='';args=(w['client_id'],w['day'],*fargs)
        if cursor:
            extra=' AND (w.day<? OR (w.day=? AND e.id<?))'
            args+= (cursor[0],cursor[0],cursor[1])
        rows=allrows(c,sql+extra+' ORDER BY w.day DESC,e.id DESC LIMIT 200',args)
        for r in rows:
            if r['day']!=group_day:
                finish_group()
                if not remaining:break
                group_day=r['day'];group={}
            key=comparison_identity(r)
            if key not in remaining:continue
            sets=comparison_sets(r['results'])
            if sets:group.setdefault(key,[]).append(sets)
        if not remaining:break
        if len(rows)<200:
            finish_group()
            break
        cursor=(rows[-1]['day'],rows[-1]['id'])
    return result



def copy_week(c,cid,p,apply):
    # A week is Monday through Sunday in the same timezone as reminders.
    source=date.fromisoformat(dayval(p.get('source')))
    source-=timedelta(days=source.weekday())
    today=datetime.now(TZ).date()
    weeks=number(str(p.get('weeks',1)),1,12,'Количество недель: 1–12')
    try:
        first=date.fromisoformat(dayval(p['start'])) if p.get('start') else max(source+timedelta(days=7),today)
        first-=timedelta(days=first.weekday())
        end=first+timedelta(days=7*weeks-1)
        last=source+timedelta(days=6)
    except OverflowError:raise APIError('Некорректная дата',400)
    check(first>last and first+timedelta(days=6)>=today,'Выберите более позднюю неделю',400)
    plans=allrows(c,"""SELECT w.id,w.day,w.title,w.notes,w.status FROM fc_workouts w
        WHERE w.client_id=? AND w.day BETWEEN ? AND ? AND NOT EXISTS
        (SELECT 1 FROM fc_gym_members m WHERE m.workout_id=w.id) ORDER BY w.day""",
        (cid,source.isoformat(),last.isoformat()))
    by_id={w['id']:w for w in plans}
    for w in plans:w['ex']=[]
    if plans:
        fields='position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan'.split(',')
        sql='SELECT workout_id,'+','.join(fields)+' FROM fc_exercises WHERE workout_id IN ('+','.join('?' for _ in plans)+') ORDER BY position,id'
        for row in allrows(c,sql,tuple(by_id)):
            by_id[row['workout_id']]['ex'].append([row[k] for k in fields])
    args=(cid,first.isoformat(),end.isoformat())
    booked={r['day'] for r in allrows(c,'SELECT day FROM fc_workouts WHERE client_id=? AND day BETWEEN ? AND ?',args)}
    gym_days={r['day'] for r in allrows(c,"""SELECT s.day FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id
        WHERE m.client_id=? AND s.day BETWEEN ? AND ? AND s.status<>'cancelled'""",args)}
    entries=[]
    for week in range(weeks):
        for w in plans:
            d=first+timedelta(days=week*7+date.fromisoformat(w['day']).weekday())
            day=d.isoformat()
            reason='past' if d<today else 'gym' if day in gym_days else 'busy' if day in booked else ''
            entries.append(dict(day=day,week=week,source_id=w['id'],skip=reason))
    revision=hashlib.sha256(json.dumps([cid,plans,entries],ensure_ascii=False,sort_keys=True).encode()).hexdigest()
    if not apply:
        summary=[dict(id=w['id'],title=w['title'],day=w['day'],rest=w['status']=='rest',count=len(w['ex'])) for w in plans]
        return dict(source=source.isoformat(),start=first.isoformat(),weeks=weeks,plans=summary,entries=entries,revision=revision)
    check(p.get('revision')==revision,'Расписание изменилось. Обновите предпросмотр.',409)
    dates=p.get('dates')
    check(isinstance(dates,list) and dates and all(isinstance(d,str) for d in dates) and len(set(dates))==len(dates),'Некорректная дата',400)
    available={e['day']:e['source_id'] for e in entries if not e['skip']}
    check(set(dates)<=set(available),'На эту дату уже есть запись',409)
    workouts=[]; exercises=[]
    for d in sorted(dates):
        src=by_id[available[d]];wid=uid()
        rest=src['status']=='rest'
        workouts.append((wid,cid,d,src['title'],src['notes'],'rest' if rest else 'planned'))
        if not rest:
            exercises.extend((uid(),wid,*values) for values in src['ex'])
    cur=c.cursor()
    try:
        for sql,rows in [
            ("INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,?,'')",workouts),
            ("INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'[]')",exercises)]:
            if rows:cur.executemany(sql.replace('?','%s') if DSN else sql,rows)
    finally:cur.close()
    enqueue(c,cid,'Тренировочный план обновлён.')
    return dict(created=len(workouts),first=min(dates))


# Reusable weekly plans are independent snapshots, never linked to client results.
WEEK_TEMPLATE_FIELDS=('position','name','sets','reps','weight','video','notes','library_id','rest_seconds','set_plan')

def week_template_start(value):
    try:
        d=date.fromisoformat(dayval(value))
        first=d-timedelta(days=d.weekday())
        first+timedelta(days=6)
        return first
    except OverflowError:
        raise APIError('Некорректная дата',400)

def week_template_hash(value):
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def week_template_summary(days):
    return [{'id':str(d['offset']),'offset':d['offset'],'title':d['title'],'rest':d['rest'],'count':len(d['exercises'])} for d in days]

def week_template_source(c,cid,source):
    first=week_template_start(source)
    plans=allrows(c,"""SELECT w.id,w.day,w.title,w.notes,w.status
      FROM fc_workouts w WHERE w.client_id=? AND w.day BETWEEN ? AND ?
      AND NOT EXISTS(SELECT 1 FROM fc_gym_members m WHERE m.workout_id=w.id)
      ORDER BY w.day""",(cid,first.isoformat(),(first+timedelta(days=6)).isoformat()))
    by_id={w['id']:{'offset':date.fromisoformat(w['day']).weekday(),'title':w['title'],'notes':w['notes'],
                     'rest':w['status']=='rest','exercises':[]} for w in plans}
    if plans:
        for r in allrows(c,'SELECT workout_id,'+','.join(WEEK_TEMPLATE_FIELDS)+' FROM fc_exercises WHERE workout_id IN ('+','.join('?' for _ in plans)+') ORDER BY position,id',tuple(by_id)):
            d=by_id[r['workout_id']]
            if not d['rest']:
                e={k:r[k] for k in WEEK_TEMPLATE_FIELDS};e['set_plan']=json.loads(e['set_plan']);d['exercises'].append(e)
    # Ignore empty exercises-in-progress, but retain deliberately assigned rest days.
    days=[d for d in by_id.values() if d['rest'] or d['exercises']]
    return first,days,week_template_hash([cid,first.isoformat(),days])

def week_template_record(c,owner,ident):
    t=one(c,'SELECT * FROM fc_week_templates WHERE id=? AND coach_id=?',(clean(ident,40),owner))
    check(t,'Шаблон не найден',404);return t

def week_template_api(c,action,p,u):
    check(u['role']=='coach');owner=u['id']
    # All mutations (including the apply preview recheck) share the existing coach lock.
    if action in ('week_template_save','week_template_rename','week_template_delete','week_template_apply'):
        if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(owner,))
        else:q(c,'BEGIN IMMEDIATE')
    if action=='week_template_list':
        rows=allrows(c,'SELECT * FROM fc_week_templates WHERE coach_id=? ORDER BY created DESC,id',(owner,))
        return {'items':[{'id':r['id'],'title':r['title'],'created':r['created'],'days':week_template_summary(json.loads(r['days_json']))} for r in rows]}
    if action in ('week_template_rename','week_template_delete'):
        t=week_template_record(c,owner,p.get('id'))
        if action=='week_template_delete':
            q(c,'DELETE FROM fc_week_templates WHERE id=? AND coach_id=?',(t['id'],owner))
        else:
            q(c,'UPDATE fc_week_templates SET title=? WHERE id=? AND coach_id=?',(required(p.get('title'),120),t['id'],owner))
        return {'ok':True}
    if action in ('week_template_source','week_template_save'):
        client=target(c,u,p);cid=client['id']
        first,days,revision=week_template_source(c,cid,p.get('source'))
        if action=='week_template_source':
            return {'source':first.isoformat(),'days':week_template_summary(days),'revision':revision}
        check(revision==p.get('revision'),'Расписание изменилось. Обновите предпросмотр.',409)
        offsets=p.get('offsets')
        check(isinstance(offsets,list) and 1<=len(offsets)<=7 and all(type(x) is int and 0<=x<=6 for x in offsets)
              and len(set(offsets))==len(offsets) and set(offsets)<={d['offset'] for d in days},'Некорректная дата',400)
        chosen=[d for d in days if d['offset'] in offsets]
        if p.get('keep_notes') is not True:
            for d in chosen:
                d['notes']=''
                for e in d['exercises']:e['notes']=''
        title=required(p.get('title'),120)
        nonce=p.get('batch')
        check(isinstance(nonce,str) and re.fullmatch('[a-f0-9]{32}',nonce),'Некорректный запрос',400)
        tid=uuid.uuid5(uuid.NAMESPACE_URL,'stillmore:weekly-template:'+owner+':'+nonce).hex
        encoded=json.dumps(chosen,ensure_ascii=False,sort_keys=True)
        old=one(c,'SELECT * FROM fc_week_templates WHERE id=? AND coach_id=?',(tid,owner))
        if old:
            check(old['title']==title and old['days_json']==encoded,'Обновите предпросмотр',409)
            return {'id':tid,'replayed':True}
        q(c,'INSERT INTO fc_week_templates(id,coach_id,title,days_json,created) VALUES(?,?,?,?,?)',(tid,owner,title,encoded,now()))
        return {'id':tid}
    check(action in ('week_template_preview','week_template_apply'),'Неизвестное действие',404)
    client=target(c,u,p);cid=client['id']
    check(not one(c,'SELECT client_id FROM fc_client_profiles WHERE client_id=? AND archived=1',(cid,)),'Сначала восстановите клиента из архива',409)
    t=week_template_record(c,owner,p.get('id'));days=json.loads(t['days_json'])
    today=datetime.now(TZ).date()
    first=week_template_start(p.get('start') or today.isoformat())
    weeks=number(str(p.get('weeks',1)),1,12,'Количество недель: 1–12')
    try:end=first+timedelta(days=weeks*7-1)
    except OverflowError:raise APIError('Некорректная дата',400)
    keep_weights=p.get('keep_weights') is True
    args=(cid,first.isoformat(),end.isoformat())
    booked={r['day'] for r in allrows(c,'SELECT day FROM fc_workouts WHERE client_id=? AND day BETWEEN ? AND ?',args)}
    gym_days={r['day'] for r in allrows(c,"""SELECT s.day FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id
       WHERE m.client_id=? AND s.day BETWEEN ? AND ? AND s.status<>'cancelled'""",args)}
    entries=[]
    for week in range(weeks):
        for plan in days:
            d=first+timedelta(days=week*7+plan['offset'])
            day=d.isoformat()
            reason='past' if d<today else 'gym' if day in gym_days else 'busy' if day in booked else ''
            entries.append({'day':day,'week':week,'source_id':str(plan['offset']),'skip':reason})
    revision=week_template_hash([owner,cid,t['id'],t['title'],days,first.isoformat(),weeks,keep_weights,entries])
    if action=='week_template_preview':
        return {'id':t['id'],'client_id':cid,'start':first.isoformat(),'weeks':weeks,'keep_weights':keep_weights,
                'plans':week_template_summary(days),'entries':entries,'revision':revision}
    check(revision==p.get('revision'),'Расписание изменилось. Обновите предпросмотр.',409)
    dates=p.get('dates')
    check(isinstance(dates,list) and 1<=len(dates)<=84 and all(isinstance(x,str) for x in dates) and len(set(dates))==len(dates),'Некорректная дата',400)
    available={x['day']:x['source_id'] for x in entries if not x['skip']}
    check(set(dates)<=set(available),'На эту дату уже есть запись',409)
    plans={str(d['offset']):d for d in days}
    workouts=[];exercises=[]
    lids={e['library_id'] for d in days for e in d['exercises'] if e['library_id']}
    # The identity of archived exercises is retained for weekly plans too.
    ids=sorted(lids)
    for offset in range(0,len(ids),300):
        part=ids[offset:offset+300]
        found=allrows(c,'SELECT id FROM fc_library WHERE coach_id=? AND id IN ('+','.join('?' for _ in part)+')',(owner,*part))
        check(len(found)==len(part),'Упражнение библиотеки не найдено',404)
    for day in sorted(dates):
        plan=plans[available[day]];wid=uid()
        workouts.append((wid,cid,day,plan['title'],plan['notes'],'rest' if plan['rest'] else 'planned'))
        for e in plan['exercises']:
            exercises.append((uid(),wid,*[e[k] for k in WEEK_TEMPLATE_FIELDS[:4]],e['weight'] if keep_weights else '',
                              *[e[k] for k in WEEK_TEMPLATE_FIELDS[5:-1]],encode_plan(e['set_plan'],e['sets'],not keep_weights)))
    cur=c.cursor()
    try:
        for sql,rows in [
            ("INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,?,'')",workouts),
            ("INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'[]')",exercises)]:
            if rows:cur.executemany(sql.replace('?','%s') if DSN else sql,rows)
    finally:cur.close()
    enqueue(c,cid,'Тренировочный план обновлён.')
    return {'created':len(workouts),'first':min(dates)}



def transfer_exercises(c,owner,client,p):
    cid=client['id']
    src=pack(c,workout(c,client,p.get('workout_id')))
    dest=dayval(p.get('day'))
    check(dest!=src['day'],'Выберите другую дату',400)
    check(src['status'] in ('planned','done') and p.get('revision')==plan_revision(src),'План или результаты изменились. Откройте тренировку заново.',409)
    mode=p.get('mode')
    items=p.get('items')
    check(mode in ('copy','move') and isinstance(items,list) and items and all(isinstance(x,dict) for x in items),'Некорректный запрос',400)
    choices={required(x.get('id'),40):x.get('load') for x in items}
    selected=[e for e in src['exercises'] if e['id'] in choices]
    check(len(selected)==len(items) and all(v in ('plan','actual') for v in choices.values()),'Некорректный запрос',400)
    target=pack(c,one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,dest)))
    check('destination' in p and p['destination']==(plan_revision(target) if target else None),'План или результаты изменились. Откройте тренировку заново.',409)
    if target:
        check(target['status']=='planned','На эту дату уже есть запись',409)
        if one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(target['id'],)):
            check(gym_permission(c,owner,target),'Запись закрыта',409)
    if mode=='move':
        check(src['status']=='planned' and all(v=='plan' for v in choices.values()),'Некорректный запрос',400)
        check(not one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(src['id'],)),'Перенесите занятие в разделе «В зале»',409)
        for e in selected:
            check(not (e['client_comment'] or e['coach_reply'] or any(r.get('done') or r.get('weight') or r.get('reps') for r in e['results'])),'Есть записанные результаты',409)
        if len(selected)==len(src['exercises']):
            check(not target and not one(c,"SELECT s.id FROM fc_gym_sessions s JOIN fc_gym_members m ON s.id=m.session_id WHERE m.client_id=? AND s.day=? AND s.status<>'cancelled'",(cid,dest)),'На эту дату уже есть запись',409)
            q(c,'UPDATE fc_workouts SET day=? WHERE id=? AND client_id=?',(dest,src['id'],cid))
            enqueue(c,cid,'Тренировочный план обновлён.')
            return {'id':src['id'],'count':len(selected)}
    wid=target['id'] if target else uid()
    if not target:
        q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,'','planned','')",(wid,cid,dest,required(p.get('title',src['title']),120)))
    pos=max((e['position'] for e in target['exercises']),default=0) if target else 0
    for e in selected:
        pos+=1
        if mode=='move':
            q(c,'UPDATE fc_exercises SET workout_id=?,position=? WHERE id=? AND workout_id=?',(wid,pos,e['id'],src['id']))
            continue
        count,reps,weight,rows=e['sets'],e['reps'],e['weight'],e['set_plan']
        if choices[e['id']]=='actual':
            rows=[{'weight':r.get('weight',''),'reps':r.get('reps','')} for r in e['results'] if r.get('done')]
            check(rows and all(r['reps'].strip() for r in rows),'Некорректные подходы',400)
            count,reps,weight=len(rows),rows[0]['reps'],rows[0]['weight']
        q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'[]')",
          (uid(),wid,pos,e['name'],count,reps,weight,e['video'],e['notes'],e['library_id'],e['rest_seconds'],encode_plan(rows,count)))
    if mode=='move':
        for pos,e in enumerate((e for e in src['exercises'] if e['id'] not in choices),1):
            if pos!=e['position']:q(c,'UPDATE fc_exercises SET position=? WHERE id=? AND workout_id=?',(pos,e['id'],src['id']))
    enqueue(c,cid,'Тренировочный план обновлён.')
    return {'id':wid,'count':len(selected)}


def plan_revision(plan):
    # Include recorded sets so a coach cannot silently re-plan a set just completed.
    fields=('id','name','sets','reps','weight','set_plan','rest_seconds','notes','video','results')
    snapshot=[plan['id'],plan['day'],plan['status'],plan['title'],plan['notes'],
              [[e[k] for k in fields] for e in plan['exercises']]]
    return hashlib.sha256(json.dumps(snapshot,sort_keys=True,ensure_ascii=False).encode()).hexdigest()

def quick_plan_save(c,owner,client,p):
    w=workout(c,client,p.get('workout_id'))
    check(w['status']=='planned' and w['day']==dayval(p.get('day')),'Обновите календарь',409)
    if one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(w['id'],)):
        check(gym_permission(c,owner,w),'Запись закрыта',409)
    plan=pack(c,w)
    check(p.get('revision')==plan_revision(plan),'План или результаты изменились. Откройте тренировку заново.',409)
    exercises={e['id']:e for e in plan['exercises']}
    order=p.get('order')
    changes=p.get('changes')
    check(isinstance(order,list) and len(order)==len(exercises) and all(isinstance(k,str) for k in order)
          and set(order)==set(exercises) and isinstance(changes,dict) and set(changes)<=set(exercises),'Некорректный запрос',400)
    title=required(p.get('title'),120)
    notes=clean(p.get('notes'),2000)
    updates=[]
    for pos,eid in enumerate(order,1):
        e=exercises[eid]
        x=changes.get(eid,{})
        check(isinstance(x,dict),'Некорректный запрос',400)
        count=number(str(x.get('sets',e['sets'])),1,30,'Подходы: 1–30')
        check(not e['results'] or count==e['sets'],'Нельзя изменить число подходов после записи результата',409)
        rest=number(str(x.get('rest_seconds',e['rest_seconds'])),0,600,'Отдых: 0–600 секунд')
        rows=x.get('set_plan',e['set_plan'])
        encoded=encode_plan(rows,count)
        reps=required(x.get('reps',e['reps']),40)
        weight=clean(x.get('weight',e['weight']),40)
        if rows and 'set_plan' in x:
            reps=required(rows[0]['reps'],40)
            weight=clean(rows[0].get('weight'),40)
        if x or e['position']!=pos:
            updates.append((pos,count,reps,weight,rest,encoded,eid,w['id']))
    if title!=w['title'] or notes!=w['notes']:
        q(c,'UPDATE fc_workouts SET title=?,notes=? WHERE id=?',(title,notes,w['id']))
    if updates:
        sql='UPDATE fc_exercises SET position=?,sets=?,reps=?,weight=?,rest_seconds=?,set_plan=? WHERE id=? AND workout_id=?'
        cur=c.cursor()
        try:cur.executemany(sql.replace('?','%s') if DSN else sql,updates)
        finally:cur.close()
    if updates or title!=w['title'] or notes!=w['notes']:
        enqueue(c,client['id'],'Тренировочный план обновлён.')
    return {'ok':True}

def video(v):
    s=clean(v,1000)
    if not s:return ''
    try: x=urlparse(s); ok=x.scheme=='https' and x.hostname in ('youtube.com','www.youtube.com','m.youtube.com','youtu.be') and not x.username and not x.password and x.port in (None,443)
    except ValueError: ok=False
    check(ok,'Добавьте HTTPS-ссылку YouTube',400); return s

def number(v,lo,hi,label):
    try: n=int(v)
    except (ValueError,TypeError,OverflowError): raise APIError(label)
    check(lo<=n<=hi,label,400); return n

def library_item(c,coach_id,ident,include_archived=False):
    e=one(c,'SELECT * FROM fc_library WHERE id=? AND coach_id=?'+('' if include_archived else ' AND archived=0'),(clean(ident,40),coach_id))
    check(e,'Упражнение библиотеки не найдено',404); return e

# A duplicate is scoped to the coach and normalized exercise identity.
LIB_FIELDS=('name','category','equipment','video','notes','sets','reps','rest_seconds')
LIB_DUPLICATE='Такое упражнение уже есть. Откройте его через Изменить.'
def library_key(name,category,equipment):
    def norm(v):
        return ' '.join(unicodedata.normalize('NFKC',str(v or '')).casefold().split())
    return (norm(name),re.sub(r'\s*[-–—]\s*','-',norm(category)),norm(equipment))

def library_video_key(v):
    if not v:return ''
    x=urlparse(v)
    if x.hostname=='youtu.be': key=x.path.split('/')[1] if x.path.startswith('/') else ''
    else:
        key=dict(parse_qsl(x.query)).get('v','')
        if not key:
            m=re.match(r'^/(?:shorts|embed|live)/([^/]+)',x.path)
            key=m.group(1) if m else ''
    return key if re.fullmatch(r'[A-Za-z0-9_-]{11}',key or '') else v

def save_library(c,ident,p):
    # Serialize create/edit/archive/restore for each coach across workers.
    if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
    else:q(c,'BEGIN IMMEDIATE')
    lid=clean(p.get('id'),40)
    old=library_item(c,ident,lid) if lid else None
    vals=(required(p.get('name'),120),required(p.get('category'),80),clean(p.get('equipment'),80),video(p.get('video')),clean(p.get('notes'),1000),number(p.get('sets',3),1,30,'Подходы: 1–30'),required(p.get('reps'),40),number(p.get('rest_seconds',90),0,600,'Отдых: 0–600 секунд'))
    name,category,equipment,url,*_=vals
    key=library_key(name,category,equipment); vkey=library_video_key(url)
    peers=[e for e in allrows(c,'SELECT * FROM fc_library WHERE coach_id=? AND archived=0 ORDER BY id',(ident,)) if e['id']!=lid and library_key(e['name'],e['category'],e['equipment'])==key]
    def same_details(e):
        return tuple(e[k] for k in LIB_FIELDS[4:])==vals[4:]
    def conflict(e):
        other=library_video_key(e['video'])
        return not vkey or not other or other==vkey
    if old:
        # Existing duplicates remain editable; prevent an edit creating a new collision.
        oldkey=library_key(old['name'],old['category'],old['equipment'])
        oldvid=library_video_key(old['video'])
        if oldkey!=key or oldvid!=vkey:
            check(not any(conflict(e) for e in peers),LIB_DUPLICATE,409)
        q(c,'UPDATE fc_library SET name=?,category=?,equipment=?,video=?,notes=?,sets=?,reps=?,rest_seconds=? WHERE id=? AND coach_id=?',(*vals,lid,ident))
        return {'id':lid}
    # Repeated identical save is idempotent. Never replace unrelated details.
    for e in peers:
        if library_video_key(e['video'])==vkey and same_details(e):
            return {'id':e['id'],'reused':True}
    # If the earlier save lacked a video, complete that same row rather than insert a twin.
    if vkey and len(peers)==1 and not peers[0]['video'] and same_details(peers[0]):
        e=peers[0]
        q(c,'UPDATE fc_library SET video=? WHERE id=? AND coach_id=?',(url,e['id'],ident))
        return {'id':e['id'],'video_added':True}
    check(not any(conflict(e) for e in peers),LIB_DUPLICATE,409)
    lid=uid();q(c,'INSERT INTO fc_library(id,coach_id,name,category,equipment,video,notes,sets,reps,rest_seconds) VALUES(?,?,?,?,?,?,?,?,?,?)',(lid,ident,*vals))
    return {'id':lid}

def gym_session(c,owner,sid):
    s=one(c,'SELECT * FROM fc_gym_sessions WHERE id=? AND coach_id=?',(clean(sid,40),owner))
    check(s,'Запись не найдена',404); return s

def gym_members(c,sid):
    return allrows(c,"SELECT m.client_id,m.workout_id,COALESCE(NULLIF(p.display_name,''),u.name) AS name,w.status AS workout_status FROM fc_gym_members m JOIN fc_users u ON u.id=m.client_id LEFT JOIN fc_client_profiles p ON p.client_id=u.id LEFT JOIN fc_workouts w ON w.id=m.workout_id WHERE m.session_id=? ORDER BY name,u.id",(sid,))

def gym_has_results(c,wid):
    w=one(c,'SELECT status FROM fc_workouts WHERE id=?',(wid,))
    return w and (w['status']!='planned' or any(e['client_comment'] or e['coach_reply'] or any(r.get('done') or r.get('weight') or r.get('reps') for r in json.loads(e['results'])) for e in allrows(c,'SELECT results,client_comment,coach_reply FROM fc_exercises WHERE workout_id=?',(wid,))))

def pass_rows(c,owner,cid):
    return allrows(c,"SELECT p.*,(SELECT COUNT(*) FROM fc_gym_visits v WHERE v.pass_id=p.id AND v.attended=1) AS used FROM fc_gym_passes p WHERE p.coach_id=? AND p.client_id=? ORDER BY p.paid_at DESC,p.id DESC",(owner,cid))
def pass_summary(c,owner,cid):
    latest=one(c,"SELECT p.*,(SELECT COUNT(*) FROM fc_gym_visits v WHERE v.pass_id=p.id AND v.attended=1) AS used FROM fc_gym_passes p WHERE p.coach_id=? AND p.client_id=? ORDER BY p.paid_at DESC,p.id DESC LIMIT 1",(owner,cid))
    unpaid=one(c,"SELECT COUNT(*) AS n FROM fc_gym_visits v JOIN fc_gym_sessions s ON s.id=v.session_id WHERE v.client_id=? AND s.coach_id=? AND v.attended=1 AND v.pass_id IS NULL",(cid,owner))['n']
    return {'latest':latest,'remaining':max(0,latest['session_count']-latest['used']) if latest else 0,'unpaid':unpaid}
def pass_summaries(c,owner,client_ids=None):
    # Two batched queries instead of two network round-trips per client.
    if client_ids is not None:
        client_ids=list(dict.fromkeys(client_ids))
        if not client_ids:return {}
    args=(owner,); f=''
    if client_ids is not None:
        f=' AND p.client_id IN ('+','.join('?' for _ in client_ids)+')';args+=tuple(client_ids)
    rows=allrows(c,"""SELECT p.*,(SELECT COUNT(*) FROM fc_gym_visits v WHERE v.pass_id=p.id AND v.attended=1) AS used FROM fc_gym_passes p WHERE p.coach_id=?"""+f+" AND NOT EXISTS(SELECT 1 FROM fc_gym_passes n WHERE n.coach_id=p.coach_id AND n.client_id=p.client_id AND (n.paid_at>p.paid_at OR (n.paid_at=p.paid_at AND n.id>p.id)))",args)
    result={r['client_id']:{'latest':r,'remaining':max(0,r['session_count']-r['used']),'unpaid':0} for r in rows}
    filt=f.replace('p.client_id','v.client_id')
    for r in allrows(c,"SELECT v.client_id,COUNT(*) AS n FROM fc_gym_visits v JOIN fc_gym_sessions s ON s.id=v.session_id WHERE s.coach_id=? AND v.attended=1 AND v.pass_id IS NULL"+filt+' GROUP BY v.client_id',args):
        result.setdefault(r['client_id'],{'latest':None,'remaining':0,'unpaid':0})['unpaid']=r['n']
    return result

def empty_pass():return {'latest':None,'remaining':0,'unpaid':0}

def coach_followup(c,owner,day,people):
    """Short, advisory list of recent exceptions, never a judgement of attendance.
    Existing day overview supplies coach-scoped clients. All reads are bounded.
    """
    current=date.fromisoformat(day)
    def offset(n):return (current+timedelta(days=n)).isoformat()
    first,last=offset(-28),offset(7)
    states={cid:{'name':person['name'],'locked':bool(person.get('workouts_locked')),
        'past':{},'activity':set(),'expected':False,'rest':False,'recent':{},'mode_days':{}}
        for cid,person in people.items() if not person['archived']}
    if not states:return []
    # A linked gym program is not an online plan. Its checked results may still
    # be evidence of recorded activity, not proof of attended visits.
    for r in allrows(c,"""SELECT w.id,w.client_id,w.day,w.status,m.session_id,
        EXISTS(SELECT 1 FROM fc_exercises x WHERE x.workout_id=w.id) AS has_exercise,e.results
        FROM fc_users u JOIN fc_workouts w ON w.client_id=u.id
        LEFT JOIN fc_client_profiles p ON p.client_id=u.id
        LEFT JOIN fc_gym_members m ON m.workout_id=w.id
        LEFT JOIN fc_exercises e ON e.workout_id=w.id AND w.day<=?
          AND w.status NOT IN ('done','rest') AND e.results NOT IN ('[]','')
        WHERE u.coach_id=? AND u.role='client' AND COALESCE(p.archived,0)=0
        AND w.day BETWEEN ? AND ? ORDER BY w.day,w.id""",(day,owner,first,last)):
        a=states.get(r['client_id'])
        if a is None:continue
        d=r['day'];gym=r['session_id'] is not None
        if not gym and a['locked']:continue
        if r['status']=='rest':
            # An upcoming explicit rest is a conservative indication of a pause.
            if not gym and d>=day:a['rest']=True
            continue
        if gym:
            if d<=day and (r['status']=='done' or comparison_sets(r['results'])):
                a['activity'].add(d);a['mode_days']['gym']=max(a['mode_days'].get('gym',''),d)
            continue
        if not r['has_exercise']:continue
        if d>=day and r['status']=='planned':a['expected']=True
        if d<=day:
            if r['status']=='done' or comparison_sets(r['results']):
                a['activity'].add(d)
            # Use actual programs containing exercises, not empty calendar stubs.
            if d<day or r['status']=='done':
                a['past'][d]=r['status']
                a['recent'][d]='online'
                a['mode_days']['online']=max(a['mode_days'].get('online',''),d)
    # Explicit attendance only; a booking without a visit is not an absence.
    for r in allrows(c,"""SELECT s.day,s.status,m.client_id,v.attended
        FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id
        JOIN fc_users u ON u.id=m.client_id
        LEFT JOIN fc_client_profiles p ON p.client_id=u.id
        LEFT JOIN fc_gym_visits v ON v.session_id=s.id AND v.client_id=m.client_id
        WHERE s.coach_id=? AND u.coach_id=? AND u.role='client'
        AND COALESCE(p.archived,0)=0 AND s.day BETWEEN ? AND ? AND s.status<>'cancelled'""",
        (owner,owner,first,last)):
        a=states.get(r['client_id'])
        if a is None:continue
        d=r['day']
        if d>=day and r['status']=='planned':a['expected']=True
        if d<=day and r['attended']==1:
            a['activity'].add(d);a['recent'][d]='gym'
            a['mode_days']['gym']=max(a['mode_days'].get('gym',''),d)
    out=[]
    for cid,a in states.items():
        # One action per client, only for recent history; an explicit pause
        # suppresses advisory flags. Existing payment/chat alerts remain separate.
        if a['rest']:continue
        unfinished=[]
        for d,status in sorted(a['past'].items(),reverse=True):
            if d<offset(-14) or status not in ('planned','missed'):break
            unfinished.append(d)
        if len(unfinished)>=2:
            reason='unfinished';dest=unfinished[0];mode='online'
        elif len(a['activity'])>=2 and max(a['activity'])<offset(-7):
            reason='inactive';dest='';mode='chat'
        elif not a['expected'] and len([d for d in a['recent'] if d>=offset(-21)])>=2:
            reason='no_plan';dest=offset(1)
            mode=max(a['mode_days'],key=lambda x:(a['mode_days'][x],x=='online'))
        else:continue
        out.append({'id':cid,'name':a['name'],'reason':reason,'day':dest,'mode':mode})
    rank={'unfinished':0,'inactive':1,'no_plan':2}
    out.sort(key=lambda x:(rank[x['reason']],x['name'].casefold(),x['id']))
    return out


def coach_today(c,owner):
    """A read-only daily overview; all data is scoped to the authenticated coach."""
    day=datetime.now(TZ).date().isoformat()
    clients=allrows(c,"""SELECT u.id,COALESCE(NULLIF(p.display_name,''),u.name) AS name,
      COALESCE(p.archived,0) AS archived,COALESCE(p.workouts_locked,0) AS workouts_locked,a.telegram_id AS linked_telegram,
      (SELECT COUNT(*) FROM fc_messages m WHERE m.client_id=u.id AND m.sender_id<>? AND m.read_at IS NULL) AS unread
      FROM fc_users u LEFT JOIN fc_client_profiles p ON p.client_id=u.id
      LEFT JOIN fc_gym_aliases a ON a.client_id=u.id
      WHERE u.coach_id=? AND u.role='client' ORDER BY name,u.id""",(owner,owner))
    people={u['id']:u for u in clients}
    sessions=allrows(c,"SELECT id,day,start_min,duration,title,status FROM fc_gym_sessions WHERE coach_id=? AND day=? ORDER BY start_min,id",(owner,day))
    gym={s['id']:{**s,'members':[]} for s in sessions}
    for m in allrows(c,"""SELECT m.session_id,m.client_id,v.attended FROM fc_gym_members m
      JOIN fc_gym_sessions s ON s.id=m.session_id JOIN fc_users u ON u.id=m.client_id
      LEFT JOIN fc_gym_visits v ON v.session_id=m.session_id AND v.client_id=m.client_id
      WHERE s.coach_id=? AND s.day=? AND u.coach_id=? AND u.role='client' ORDER BY m.client_id""",(owner,day,owner)):
        gym[m['session_id']]['members'].append({'id':m['client_id'],'name':people[m['client_id']]['name'],'attended':m['attended']})
    # Distinguish online training from a linked gym programme so it is never counted twice.
    online={}
    for r in allrows(c,"""SELECT w.id,w.client_id,w.title,w.status,e.sets,e.results
      FROM fc_workouts w JOIN fc_users u ON u.id=w.client_id LEFT JOIN fc_exercises e ON e.workout_id=w.id
      WHERE u.coach_id=? AND u.role='client' AND w.day=? AND w.status<>'rest'
      AND NOT EXISTS(SELECT 1 FROM fc_gym_members m WHERE m.workout_id=w.id)
      ORDER BY w.client_id,w.id,e.position,e.id""",(owner,day)):
        x=online.setdefault(r['id'],{'id':r['id'],'client_id':r['client_id'],'name':people[r['client_id']]['name'],
                                     'title':r['title'],'status':r['status'],'total':0,'completed':0,'started':False})
        if r['sets'] is not None:
            x['total']+=r['sets']
            results=json.loads(r['results'] or '[]')
            x['completed']+=sum(1 for v in results if v.get('done') is True)
            x['started']=x['started'] or any(v.get('done') or v.get('weight') or v.get('reps') for v in results)
    # Only actual unpaid visits are called unpaid. Lack of a pass alone is not a debt.
    summaries=pass_summaries(c,owner)
    today_gym_ids={m['id'] for s in gym.values() if s['status']=='planned' for m in s['members']}
    attention=[]
    for u in clients:
        m=summaries.get(u['id'],empty_pass())
        renew=bool(not u['archived'] and m['latest'] and m['remaining']<=1)
        no_pass=bool(not u['archived'] and not m['latest'] and u['id'] in today_gym_ids)
        if m['unpaid'] or renew or no_pass:
            attention.append({'id':u['id'],'name':u['name'],'unpaid':m['unpaid'],'remaining':m['remaining'],
                              'capacity':m['latest']['session_count'] if m['latest'] else None,'renew':renew,'no_pass':no_pass})
    attention.sort(key=lambda a:(not bool(a['unpaid']),not a['renew'],a['remaining'],a['name'].casefold(),a['id']))
    order={'planned':0,'done':2,'missed':3}
    online_items=sorted(online.values(),key=lambda x:(order.get(x['status'],4),not x['started'],x['name'].casefold(),x['id']))
    messages=sorted(({'id':u['id'],'name':u['name'],'unread':u['unread']} for u in clients if u['unread']),key=lambda u:(-u['unread'],u['name'].casefold(),u['id']))
    return {'day':day,'gym':list(gym.values()),'online':online_items,'messages':messages,'attention':attention,'clients':clients,'followup':coach_followup(c,owner,day,people)}


def gym_api(c,action,p,owner):
    if action=='gym_groups':
        rows=allrows(c,'SELECT * FROM fc_gym_groups WHERE coach_id=? ORDER BY created,id',(owner,))
        clients={r['id']:r for r in allrows(c,"SELECT u.id,COALESCE(NULLIF(p.display_name,''),u.name) AS name,COALESCE(p.archived,0) AS archived FROM fc_users u LEFT JOIN fc_client_profiles p ON p.client_id=u.id WHERE u.coach_id=? AND u.role='client'",(owner,))}
        items=[]
        for r in rows:
            ids=json.loads(r['members_json']); members=[clients[x] for x in ids if x in clients]
            kind=group_kind(ids); n=group_number(r['name'],kind)
            items.append({'id':r['id'],'name':f"{'Пара' if kind=='pair' else 'Тройка'} {n}",'number':n,'kind':kind,'client_ids':ids,'members':members,'available':len(members)==len(ids) and not any(m['archived'] for m in members)})
        items.sort(key=lambda g:(g['kind'],g['number']))
        return {'items':items}
    if action in ('gym_group_save','gym_group_delete'):
        if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(owner,))
        else:q(c,'BEGIN IMMEDIATE')
        gid=clean(p.get('id'),40)
        existing=one(c,'SELECT * FROM fc_gym_groups WHERE id=? AND coach_id=?',(gid,owner)) if gid else None
        if gid:check(existing,'Группа не найдена',404)
        if action=='gym_group_delete':
            check(gid,'Группа не найдена',404);q(c,'DELETE FROM fc_gym_groups WHERE id=? AND coach_id=?',(gid,owner));return {'ok':True}
        ids=p.get('client_ids')
        check(isinstance(ids,list) and 2<=len(ids)<=3 and all(isinstance(x,str) for x in ids) and len(set(ids))==len(ids),'Выберите 2 или 3 разных клиентов')
        for cid in ids:
            check(one(c,"SELECT u.id FROM fc_users u LEFT JOIN fc_client_profiles p ON p.client_id=u.id WHERE u.id=? AND u.coach_id=? AND u.role='client' AND COALESCE(p.archived,0)=0",(cid,owner)),'Клиент недоступен')
        kind=group_kind(ids); n=group_number(existing['name'],kind) if existing else None
        if n is None:
            numbers=[group_number(r['name'],kind) for r in allrows(c,'SELECT name FROM fc_gym_groups WHERE coach_id=?',(owner,))]
            n=max((v for v in numbers if v is not None),default=0)+1
        name=f'{kind}:{n}'
        if gid:q(c,'UPDATE fc_gym_groups SET name=?,members_json=? WHERE id=? AND coach_id=?',(name,json.dumps(ids),gid,owner))
        else:
            gid=uid();q(c,'INSERT INTO fc_gym_groups(id,coach_id,name,members_json,created) VALUES(?,?,?,?,?)',(gid,owner,name,json.dumps(ids),now()))
        return {'id':gid}
    if action=='gym_list':
        day=dayval(p.get('day')); rows=allrows(c,"SELECT * FROM fc_gym_sessions WHERE coach_id=? AND day=? ORDER BY start_min,id",(owner,day))
        if not rows:return {'items':[]}
        members=allrows(c,"""SELECT m.session_id,m.client_id,m.workout_id,COALESCE(NULLIF(p.display_name,''),u.name) AS name,w.status AS workout_status FROM fc_gym_members m JOIN fc_gym_sessions s ON s.id=m.session_id JOIN fc_users u ON u.id=m.client_id LEFT JOIN fc_client_profiles p ON p.client_id=u.id LEFT JOIN fc_workouts w ON w.id=m.workout_id WHERE s.coach_id=? AND s.day=? ORDER BY name,u.id""",(owner,day))
        summaries=pass_summaries(c,owner,[m['client_id'] for m in members])
        visits={(v['session_id'],v['client_id']):{'attended':v['attended'],'pass_id':v['pass_id']} for v in allrows(c,"SELECT v.session_id,v.client_id,v.attended,v.pass_id FROM fc_gym_visits v JOIN fc_gym_sessions s ON s.id=v.session_id WHERE s.coach_id=? AND s.day=?",(owner,day))}
        by_session={r['id']:[] for r in rows}
        for m in members:
            sid=m.pop('session_id');cid=m['client_id'];m['membership']=summaries.get(cid,empty_pass());m['visit']=visits.get((sid,cid));by_session[sid].append(m)
        for r in rows:r['members']=by_session[r['id']]
        return {'items':rows}
    if action=='gym_previous_results':
        s=gym_session(c,owner,p.get('id'))
        plans=allrows(c,"""SELECT w.* FROM fc_gym_members m JOIN fc_users u ON u.id=m.client_id
            JOIN fc_workouts w ON w.id=m.workout_id AND w.client_id=m.client_id
            WHERE m.session_id=? AND u.role='client' AND u.coach_id=?""",(s['id'],owner))
        return {'items':[item for w in plans for item in previous_results(c,w)]}
    if action=='gym_workspace':
        s=gym_session(c,owner,p.get('id')); ms=gym_members(c,s['id'])
        for m in ms:
            m['membership']=pass_summary(c,owner,m['client_id'])
            w=one(c,'SELECT * FROM fc_workouts WHERE id=? AND client_id=?',(m['workout_id'],m['client_id'])) if m['workout_id'] else None
            m['program']=pack(c,w)
            m['existing']=one(c,'SELECT id,status FROM fc_workouts WHERE client_id=? AND day=?',(m['client_id'],s['day'])) if not w else None
        return {'session':{**s,'members':ms}}
    # Serialize changes to a coach's schedule (SQLite write transaction / PostgreSQL row lock).
    if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(owner,))
    else:q(c,'BEGIN IMMEDIATE')
    if action in ('gym_pass_info','gym_pass_buy'):
        cid=clean(p.get('client_id'),40)
        check(one(c,"SELECT id FROM fc_users WHERE id=? AND coach_id=? AND role='client'",(cid,owner)),'Клиент недоступен')
        if action=='gym_pass_info':
            return {'summary':pass_summary(c,owner,cid),'passes':pass_rows(c,owner,cid),'visits':allrows(c,"SELECT s.id AS session_id,s.day,s.title,v.attended,v.pass_id FROM fc_gym_visits v JOIN fc_gym_sessions s ON s.id=v.session_id WHERE s.coach_id=? AND v.client_id=? ORDER BY s.day DESC,s.start_min DESC LIMIT 100",(owner,cid))}
        check(not pass_summary(c,owner,cid)['remaining'],'Сначала используйте текущий абонемент',409)
        price=number(str(p.get('price')),100,500,'Цена: 100–500 лари')
        count=number(str(p.get('session_count',10)),8,15,'Количество занятий: 8–15')
        new=uid()
        q(c,'INSERT INTO fc_gym_passes(id,coach_id,client_id,price_tetri,paid_at,session_count) VALUES(?,?,?,?,?,?)',(new,owner,cid,price*100,now(),count))
        if p.get('settle_unpaid') is True:
            visits=allrows(c,"SELECT v.session_id FROM fc_gym_visits v JOIN fc_gym_sessions s ON s.id=v.session_id WHERE s.coach_id=? AND v.client_id=? AND v.attended=1 AND v.pass_id IS NULL ORDER BY s.day,s.start_min,s.id LIMIT ?",(owner,cid,count))
            for v in visits:q(c,'UPDATE fc_gym_visits SET pass_id=? WHERE session_id=? AND client_id=? AND pass_id IS NULL',(new,v['session_id'],cid))
        return {'ok':True,'summary':pass_summary(c,owner,cid)}
    if action=='gym_client_invite':
        cid=clean(p.get('client_id'),40);check(cid.startswith('local_') and one(c,"SELECT id FROM fc_users WHERE id=? AND coach_id=? AND role='client'",(cid,owner)),'Клиент недоступен');check(not one(c,'SELECT telegram_id FROM fc_gym_aliases WHERE client_id=?',(cid,)),'Клиент уже подключил Telegram',409)
        for _ in range(12):
            code='FIT-'+''.join(secrets.choice('ABCDEFGHJKLMNPQRSTUVWXYZ23456789') for _ in range(6))
            if q(c,'INSERT INTO fc_invites(code,coach_id,label,expires) VALUES(?,?,?,?) ON CONFLICT(code) DO NOTHING',(code,owner,'Подключение профиля',int(time.time())+7*86400)).rowcount==1:
                q(c,'INSERT INTO fc_gym_link_invites(code,client_id) VALUES(?,?)',(code,cid));return {'code':code}
        raise APIError('Не удалось создать код',409)
    if action=='gym_client_create':
        name=required(p.get('name'),80); ident='local_'+uid()[:32]
        q(c,"INSERT INTO fc_users(id,name,role,coach_id) VALUES(?,?,'client',?)",(ident,name,owner))
        return {'id':ident}
    if action=='gym_save':
        sid=clean(p.get('id'),40); old=gym_session(c,owner,sid) if sid else None
        check(not old or old['status']=='planned','Запись закрыта',409)
        day=dayval(p.get('day')); start=number(p.get('start_min'),0,1439,'Некорректное время'); duration=number(p.get('duration'),15,240,'Длительность: 15–240 мин');check(start+duration<=1440,'Занятие должно закончиться в этот день')
        ids=p.get('client_ids');check(isinstance(ids,list) and 1<=len(ids)<=3 and all(isinstance(x,str) for x in ids) and len(set(ids))==len(ids),'Выберите от 1 до 3 разных клиентов')
        for cid in ids:check(one(c,"SELECT id FROM fc_users WHERE id=? AND coach_id=? AND role='client'",(cid,owner)),'Клиент недоступен')
        for cid in ids:check(not one(c,'SELECT client_id FROM fc_client_profiles WHERE client_id=? AND archived=1',(cid,)),'Сначала восстановите клиента из архива',409)
        title=required(p.get('title'),120); notes=clean(p.get('notes'),2000)
        repeat=number(p.get('repeat',1),1,12,'Повтор: 1–12 недель');check(not old or repeat==1,'Повтор доступен только для новой записи')
        members=gym_members(c,sid) if old else []
        for m in members:
            if m['workout_id']:
                check(m['client_id'] in ids,'Сначала отсоедините программу участника (история сохранится)',409)
                if day!=old['day']:
                    check(not gym_has_results(c,m['workout_id']),'Нельзя переносить на другой день программу с результатами',409)
                    check(not one(c,'SELECT id FROM fc_workouts WHERE client_id=? AND day=?',(m['client_id'],day)),'У клиента уже есть программа на новую дату',409)
        for i in range(repeat):
            d=(date.fromisoformat(day)+timedelta(days=7*i)).isoformat()
            check(not one(c,"SELECT id FROM fc_gym_sessions WHERE coach_id=? AND day=? AND status<>'cancelled' AND id<>? AND start_min<? AND start_min+duration>?",(owner,d,sid,start+duration,start)),'Пересечение расписания: '+d,409)
            # Existing calendar supports one program per client per day.
            for cid in ids:
                check(not one(c,"SELECT s.id FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id WHERE s.coach_id=? AND s.day=? AND s.status<>'cancelled' AND s.id<>? AND m.client_id=?",(owner,d,sid,cid)),'У клиента уже есть занятие в зале на '+d,409)
            new_id=sid or uid()
            if old:
                q(c,'UPDATE fc_gym_sessions SET day=?,start_min=?,duration=?,title=?,notes=? WHERE id=?',(d,start,duration,title,notes,new_id))
                for m in members:
                    if m['client_id'] not in ids:q(c,'DELETE FROM fc_gym_members WHERE session_id=? AND client_id=?',(new_id,m['client_id']))
                    elif m['workout_id'] and day!=old['day']:q(c,'UPDATE fc_workouts SET day=? WHERE id=?',(day,m['workout_id']))
            else:q(c,"INSERT INTO fc_gym_sessions(id,coach_id,day,start_min,duration,title,notes,status) VALUES(?,?,?,?,?,?,?,'planned')",(new_id,owner,d,start,duration,title,notes))
            for cid in ids:
                q(c,'INSERT INTO fc_gym_members(session_id,client_id) VALUES(?,?) ON CONFLICT(session_id,client_id) DO NOTHING',(new_id,cid))
                if i==0: enqueue(c,cid,'Расписание тренировок обновлено. Откройте STILLMORE.')
            if old:
                for m in members:
                    if m['client_id'] not in ids:enqueue(c,m['client_id'],'Расписание тренировок обновлено. Откройте STILLMORE.')
        return {'ok':True}
    s=gym_session(c,owner,p.get('id')); sid=s['id']
    if action=='gym_apply_template':
        check(s['status']=='planned','Запись закрыта',409)
        t=one(c,'SELECT * FROM fc_templates WHERE id=? AND coach_id=?',(clean(p.get('template_id'),40),owner));check(t,'Шаблон не найден',404)
        ms={m['client_id']:m for m in gym_members(c,sid)}
        ids=p.get('client_ids');check(isinstance(ids,list) and 1<=len(ids)<=3 and all(isinstance(x,str) for x in ids) and len(set(ids))==len(ids) and set(ids)<=set(ms),'Выберите участников')
        ex=json.loads(t['exercises']);check(ex,'Шаблон пуст')
        for e in ex:
            if e['library_id']:library_item(c,owner,e['library_id'],True)
        for cid in ids:
            m=ms[cid];w=one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,s['day']))
            if w:
                check(m['workout_id']==w['id'] and w['status']=='planned' and not pack(c,w)['exercises'],'У клиента уже есть программа: '+m['name'],409)
                wid=w['id'];q(c,'UPDATE fc_workouts SET title=?,notes=? WHERE id=?',(t['title'],t['notes'],wid))
            else:
                wid=uid();q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,'planned','')",(wid,cid,s['day'],t['title'],t['notes']))
                q(c,'UPDATE fc_gym_members SET workout_id=? WHERE session_id=? AND client_id=?',(wid,sid,cid))
            for e in ex:
                q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),wid,e['position'],e['name'],e['sets'],e['reps'],'',e['video'],e['notes'],e['library_id'],e['rest_seconds'],encode_plan(e.get('set_plan',[]),e['sets'],True)))
            enqueue(c,cid,'Назначена тренировка по шаблону.')
        return {'ok':True}
    if action=='gym_undo_visit':
        check(s['status']=='done','Занятие ещё не завершено',409)
        cid=clean(p.get('client_id'),40);v=one(c,'SELECT * FROM fc_gym_visits WHERE session_id=? AND client_id=?',(sid,cid));check(v,'Посещение не найдено',404)
        if not v['attended']:return {'ok':True}
        if v['pass_id']:
            latest=pass_summary(c,owner,cid)['latest'];check(latest and latest['id']==v['pass_id'],'Уже оформлен новый абонемент. Старое списание требует отдельной сверки.',409)
        q(c,'UPDATE fc_gym_visits SET attended=0,pass_id=NULL WHERE session_id=? AND client_id=?',(sid,cid))
        return {'ok':True}
    if action=='gym_add_shared':
        check(s['status']=='planned','Запись закрыта',409)
        e=library_item(c,owner,p.get('library_id')); ms={m['client_id']:m for m in gym_members(c,sid)}
        targets=p.get('targets');check(isinstance(targets,list) and 1<=len(targets)<=3 and all(isinstance(t,dict) for t in targets),'Выберите участников')
        ids=[clean(t.get('client_id'),40) for t in targets];check(len(set(ids))==len(ids) and set(ids)<=set(ms),'Участник недоступен',403)
        for t,cid in zip(targets,ids):
            m=ms[cid];sets=number(t.get('sets',e['sets']),1,30,'Подходы: 1–30');reps=required(t.get('reps',e['reps']),40);weight=clean(t.get('weight'),40)
            w=one(c,'SELECT * FROM fc_workouts WHERE id=? AND client_id=?',(m['workout_id'],cid)) if m['workout_id'] else one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,s['day']))
            if w:
                check(w['status']=='planned','Программа '+m['name']+' закрыта',409)
                if not m['workout_id']:
                    check(t.get('use_existing') is True,'Подтвердите использование существующей программы: '+m['name'],409)
                    check(not one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(w['id'],)),'Программа уже привязана к занятию',409)
                wid=w['id']
            else:
                wid=uid();q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,'planned','')",(wid,cid,s['day'],s['title'],s['notes']))
            if not m['workout_id']:q(c,'UPDATE fc_gym_members SET workout_id=? WHERE session_id=? AND client_id=?',(wid,sid,cid))
            pos=one(c,'SELECT COALESCE(MAX(position),0)+1 AS n FROM fc_exercises WHERE workout_id=?',(wid,))['n']
            q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),wid,pos,e['name'],sets,reps,weight,e['video'],e['notes'],e['id'],e['rest_seconds'],encode_plan(t.get('set_plan',[]),sets)))
        return {'ok':True}
    if action=='gym_save_batch':
        check(s['status']=='planned','Запись закрыта',409);ms={m['client_id']:m for m in gym_members(c,sid)}
        changes=p.get('changes');check(isinstance(changes,list) and len(changes)<=300 and all(isinstance(x,dict) for x in changes),'Некорректные результаты')
        seen=set()
        for x in changes:
            cid=clean(x.get('client_id'),40);eid=clean(x.get('id'),40);m=ms.get(cid);check(m and m['workout_id'] and eid not in seen,'Упражнение недоступно',403);seen.add(eid)
            w=one(c,'SELECT * FROM fc_workouts WHERE id=? AND client_id=?',(m['workout_id'],cid));check(w and w['status']=='planned','Программа закрыта',409)
            e=one(c,'SELECT * FROM fc_exercises WHERE id=? AND workout_id=?',(eid,w['id']));check(e,'Упражнение не найдено',404)
            current=json.loads(e['results'])
            rs=x.get('results');check(isinstance(rs,list) and len(rs)==e['sets'] and all(isinstance(r,dict) for r in rs),'Некорректные подходы')
            rs=[{'weight':clean(r.get('weight'),30),'reps':clean(r.get('reps'),30),'done':r.get('done') is True} for r in rs]
            check(current==x.get('expected') or current==rs,'Результаты изменились на другом устройстве. Обновите страницу.',409)
            if current!=rs:q(c,'UPDATE fc_exercises SET results=? WHERE id=?',(json.dumps(rs,ensure_ascii=False),eid))
        return {'ok':True}
    if action=='gym_cancel':
        check(s['status']=='planned','Запись закрыта',409)
        check(not any(m['workout_id'] for m in gym_members(c,sid)),'Сначала отсоедините программы участников. Их данные останутся в календаре.',409)
        q(c,"UPDATE fc_gym_sessions SET status='cancelled' WHERE id=?",(sid,))
        for m in gym_members(c,sid):enqueue(c,m['client_id'],'Запись в зал отменена. Проверьте расписание.')
        return {'ok':True}
    if action=='gym_complete':
        # A repeated request must not charge twice. Legacy completed sessions are not backfilled.
        if s['status']=='done':return {'ok':True}
        check(s['status']=='planned','Запись закрыта',409); ms=gym_members(c,sid)
        attended=p.get('attended_ids')
        if attended is None:
            check(ms and all(m['workout_status']=='done' for m in ms),'Завершите программы всех участников',409)
            attended=[m['client_id'] for m in ms]
        check(isinstance(attended,list) and all(isinstance(x,str) for x in attended) and len(set(attended))==len(attended) and set(attended)<=set(m['client_id'] for m in ms),'Некорректный список посещений')
        for m in ms:
            cid=m['client_id']; present=cid in attended; summary=pass_summary(c,owner,cid) if present else None
            paid=summary['latest']['id'] if summary and summary['remaining'] else None
            q(c,'INSERT INTO fc_gym_visits(session_id,client_id,pass_id,attended,recorded_at) VALUES(?,?,?,?,?)',(sid,cid,paid,int(present),now()))
            if present and (not paid or summary['remaining']<=2):
                enqueue(c,owner,'У клиента скоро закончится или уже закончился абонемент. Проверьте финансы.')
                enqueue(c,cid,'Проверьте остаток занятий в абонементе.')
        if p.get('finish_programs') is True:
            for m in ms:
                if m['client_id'] in attended and m['workout_id']:
                    w=one(c,'SELECT * FROM fc_workouts WHERE id=? AND client_id=?',(m['workout_id'],m['client_id']))
                    if w and w['status']=='planned' and any(r.get('done') for e in pack(c,w)['exercises'] for r in e['results']):
                        q(c,"UPDATE fc_workouts SET status='done' WHERE id=?",(w['id'],))
        q(c,"UPDATE fc_gym_sessions SET status='done' WHERE id=?",(sid,));return {'ok':True}
    cid=clean(p.get('client_id'),40); m=one(c,'SELECT * FROM fc_gym_members WHERE session_id=? AND client_id=?',(sid,cid));check(m,'Участник не найден',404)
    if action=='gym_detach':
        check(s['status']=='planned','Запись закрыта',409);check(not m['workout_id'] or not gym_has_results(c,m['workout_id']),'Нельзя отсоединить программу с результатами',409)
        q(c,'UPDATE fc_gym_members SET workout_id=NULL WHERE session_id=? AND client_id=?',(sid,cid));return {'ok':True}
    if action=='gym_open':
        check(s['status']!='cancelled','Запись отменена',409)
        if m['workout_id']:return {'workout_id':m['workout_id'],'day':s['day']}
        check(s['status']=='planned','Запись закрыта',409)
        w=one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,s['day']))
        if w:
            check(p.get('use_existing') is True,'На эту дату уже есть программа. Подтвердите её использование.',409)
            check(w['status']=='planned','На дату уже есть закрытая программа или отдых',409);wid=w['id']
        else:
            wid=uid();q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,'planned','')",(wid,cid,s['day'],s['title'],s['notes']))
        q(c,'UPDATE fc_gym_members SET workout_id=? WHERE session_id=? AND client_id=?',(wid,sid,cid));return {'workout_id':wid,'day':s['day']}
    raise APIError('Неизвестное действие',404)

def gym_permission(c,owner,w):
    return one(c,"SELECT s.id FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id WHERE s.coach_id=? AND s.status='planned' AND m.client_id=? AND m.workout_id=? AND s.day=?",(owner,w['client_id'],w['id'],w['day']))

def owner_api(c,action,p,ident):
    check(ident in OWNERS)
    if action=='owner_list':
        rows={r['id']:r for r in allrows(c,'SELECT * FROM fc_coach_access')}
        for cid in COACHES|OWNERS:
            rows.setdefault(cid,{'id':cid,'name':'','enabled':1})
        out=[]
        for cid,r in rows.items():
            u=one(c,"SELECT name FROM fc_users WHERE id=? AND role='coach'",(cid,))
            out.append({'id':cid,'name':u['name'] if u else r['name'] or 'Тренер','enabled':coach_allowed(c,cid),'owner':cid in OWNERS,'registered':bool(u),'clients':one(c,"SELECT COUNT(*) AS n FROM fc_users WHERE coach_id=? AND role='client'",(cid,))['n']})
        return {'items':sorted(out,key=lambda x:(not x['owner'],x['name']))}
    if action=='owner_save':
        cid=clean(p.get('id'),24);check(re.fullmatch(r'[1-9][0-9]{0,15}',cid),'Введите числовой Telegram ID',400);check(cid not in OWNERS,'Нельзя изменять доступ владельца',409)
        if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
        else:q(c,'BEGIN IMMEDIATE')
        u=one(c,'SELECT * FROM fc_users WHERE id=?',(cid,));check(not one(c,'SELECT client_id FROM fc_gym_aliases WHERE telegram_id=?',(cid,)),'Этот Telegram уже привязан к клиенту',409)
        check(not u or u['role']=='coach' or not u['coach_id'],'Аккаунт уже является клиентом тренера',409)
        enabled=int(p.get('enabled') is True);name=required(p.get('name'),80)
        q(c,'INSERT INTO fc_coach_access(id,name,enabled,created) VALUES(?,?,?,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name,enabled=excluded.enabled',(cid,name,enabled,now()))
        if enabled and u and u['role']=='client':q(c,"UPDATE fc_users SET role='coach' WHERE id=? AND coach_id IS NULL",(cid,))
        return {'ok':True}
    raise APIError('Неизвестное действие',404)

def finance(c,ident,month):
    # UTC timestamps stored in ISO format; report by Georgia local payment date.
    start=datetime.fromisoformat(month+'-01').replace(tzinfo=TZ); end=(start.replace(day=28)+timedelta(days=4)).replace(day=1)
    lo=start.astimezone(timezone.utc).isoformat(timespec='microseconds');hi=end.astimezone(timezone.utc).isoformat(timespec='microseconds')
    payments=allrows(c,'SELECT p.*,u.name FROM fc_gym_passes p JOIN fc_users u ON u.id=p.client_id WHERE p.coach_id=? AND p.paid_at>=? AND p.paid_at<? ORDER BY p.paid_at DESC,p.id DESC',(ident,lo,hi))
    clients=allrows(c,"SELECT id,name FROM fc_users WHERE coach_id=? AND role='client' ORDER BY name",(ident,)); items=[]
    summaries=pass_summaries(c,ident)
    for u in clients:
        items.append({**u,**summaries.get(u['id'],empty_pass())})
    return {'payments':payments,'total_tetri':sum(x['price_tetri'] for x in payments),'clients':items,'visits':one(c,"SELECT COUNT(*) AS n FROM fc_gym_visits v JOIN fc_gym_sessions s ON s.id=v.session_id WHERE s.coach_id=? AND s.day LIKE ? AND v.attended=1",(ident,month+'%'))['n']}

MEASURES={'weight':(15,400),'waist':(20,300),'hips':(20,300),'chest':(20,300),'arm':(8,150),'thigh':(15,200)}
def achievements(c,client):
    # Derived from saved actual results only; no public ranking or extra personal data.
    cid=client['id']
    completed=one(c,"SELECT COUNT(*) AS n FROM fc_workouts WHERE client_id=? AND status='done'",(cid,))['n']
    visits=one(c,"SELECT COUNT(*) AS n FROM fc_gym_visits WHERE client_id=? AND attended=1",(cid,))['n']
    rows=allrows(c,"SELECT w.day,e.id,e.name,e.library_id,e.results FROM fc_exercises e JOIN fc_workouts w ON w.id=e.workout_id WHERE w.client_id=? AND w.status<>'rest' ORDER BY w.day ASC,e.position ASC,e.id ASC",(cid,))
    records={}; sets=0
    for r in rows:
        key=r['library_id'] or 'legacy:'+r['name'].strip().casefold()
        for x in json.loads(r['results']):
            if not x.get('done'): continue
            sets+=1
            try:
                weight=float(str(x.get('weight','')).strip().replace(',','.'))
                reps=float(str(x.get('reps','')).strip().replace(',','.'))
            except (TypeError,ValueError):continue
            if not (math.isfinite(weight) and 0<weight<=10000 and math.isfinite(reps) and reps.is_integer() and 1<=reps<=10000):continue
            old=records.get(key)
            if old is None or (weight,reps)>(old['weight'],old['reps']):
                records[key]={'name':r['name'],'weight':weight,'reps':int(reps),'day':r['day']}
    items=sorted(records.values(),key=lambda r:(r['day'],r['name']),reverse=True)
    return {'completed':completed,'visits':visits,'sets':sets,'records':items}

def statistics_number(value,integer=False):
    # Only plain recorded numeric values, never estimated ranges or target values.
    s=str(value if value is not None else '').strip()
    if not re.fullmatch(r'\d+(?:[.,]\d+)?',s):return None
    try:n=float(s.replace(',','.'))
    except (ValueError,OverflowError):return None
    if not math.isfinite(n) or not 0<=n<=10000 or (integer and not n.is_integer()):return None
    return int(n) if integer else n

def client_statistics(c,client,p):
    # Two equal rolling calendar-day periods, ending today in Georgia.
    period=p.get('days',30)
    check(type(period) is int and period in (7,30,90),'Некорректный период',400)
    cid,owner=client['id'],client['coach_id']
    today=datetime.now(TZ).date()
    start=today-timedelta(days=period-1)
    prev=start-timedelta(days=period)
    def blank(a,b):
        return {'start':a.isoformat(),'end':b.isoformat(),'sets':0,'reps':0,'reps_sets':0,'volume':0,'volume_sets':0,
                'online':{'done':0,'unfinished':0,'today_pending':0},
                'gym':{'attended':0,'absent':0,'unconfirmed':0,'today_pending':0}}
    current=blank(start,today);previous=blank(prev,start-timedelta(days=1))
    first=start.isoformat();last=today.isoformat();args=(cid,prev.isoformat(),last)
    def into(day):return current if day>=first else previous
    # Bookings and recorded attendance are separate from workouts. A gym-linked
    # workout is not also counted as online; absence is never inferred.
    for w in allrows(c,"""SELECT w.day,w.status FROM fc_workouts w WHERE w.client_id=?
         AND w.day BETWEEN ? AND ? AND w.status<>'rest'
         AND NOT EXISTS(SELECT 1 FROM fc_gym_members m WHERE m.workout_id=w.id)""",args):
        bucket=into(w['day'])['online']
        if w['status']=='done':bucket['done']+=1
        elif w['day']==last and w['status']=='planned':bucket['today_pending']+=1
        else:bucket['unfinished']+=1
    for s in allrows(c,"""SELECT s.day,s.status,v.attended FROM fc_gym_members m
         JOIN fc_gym_sessions s ON s.id=m.session_id
         LEFT JOIN fc_gym_visits v ON v.session_id=s.id AND v.client_id=m.client_id
         WHERE m.client_id=? AND s.coach_id=? AND s.day BETWEEN ? AND ? AND s.status<>'cancelled'""",
         (cid,owner,prev.isoformat(),last)):
        bucket=into(s['day'])['gym']
        if s['attended']==1:bucket['attended']+=1
        elif s['attended']==0:bucket['absent']+=1
        elif s['day']==last and s['status']=='planned':bucket['today_pending']+=1
        else:bucket['unconfirmed']+=1
    # Weekly segments aligned backwards from today, so every full segment is
    # exactly seven days and the oldest (if partial) is clearly dated.
    weeks=[]
    end=today
    while end>=start:
        lo=max(start,end-timedelta(days=6))
        weeks.append({'start':lo.isoformat(),'end':end.isoformat(),'sets':0})
        end=lo-timedelta(days=1)
    weeks.reverse()
    week_for={}
    for week in weeks:
        lo=date.fromisoformat(week['start']);hi=date.fromisoformat(week['end'])
        while lo<=hi:
            week_for[lo.isoformat()]=week;lo+=timedelta(days=1)
    # Read only the bounded reporting window and the actual completed sets.
    for r in allrows(c,"""SELECT w.day,e.results FROM fc_workouts w JOIN fc_exercises e ON e.workout_id=w.id
        WHERE w.client_id=? AND w.day BETWEEN ? AND ? AND w.status<>'rest'
        AND e.results NOT IN ('[]','')""",args):
        bucket=into(r['day']);week=week_for.get(r['day'])
        for item in comparison_sets(r['results']):
            bucket['sets']+=1
            if week is not None:week['sets']+=1
            reps=statistics_number(item['reps'],True)
            if reps is None:continue
            bucket['reps']+=reps;bucket['reps_sets']+=1
            weight=statistics_number(item['weight'])
            if weight is not None:
                bucket['volume']+=weight*reps;bucket['volume_sets']+=1
    for b in (current,previous):b['volume']=round(b['volume'],2)
    return {'days':period,'current':current,'previous':previous,'weeks':weeks}


def progress_api(c,action,p,u,client):
    cid=client['id'];ident=u['id']
    if action=='measure_list':
        rows=allrows(c,'SELECT * FROM fc_measurements WHERE client_id=? ORDER BY day DESC,created DESC LIMIT 365',(cid,))
        return {'items':[{'id':r['id'],'day':r['day'],'values':json.loads(r['values_json']),'editable':r['author_id']==ident} for r in rows]}
    if action=='measure_save':
        d=dayval(p.get('day'));check(d<=datetime.now(TZ).date().isoformat(),'Дата замера не может быть в будущем',400); vals=p.get('values');check(isinstance(vals,dict) and set(vals)<=set(MEASURES),'Некорректные замеры',400)
        cleanvals={}
        for k,v in vals.items():
            if v is None or v=='':continue
            try:n=float(v)
            except (TypeError,ValueError):raise APIError('Введите число')
            lo,hi=MEASURES[k];check(math.isfinite(n) and lo<=n<=hi,'Проверьте значение замера',400);cleanvals[k]=round(n,1)
        check(cleanvals,'Укажите хотя бы один замер',400);mid=clean(p.get('id'),40)
        if mid:check(q(c,'UPDATE fc_measurements SET day=?,values_json=? WHERE id=? AND client_id=? AND author_id=?',(d,json.dumps(cleanvals),mid,cid,ident)).rowcount==1,'Замер недоступен',404)
        else:q(c,'INSERT INTO fc_measurements(id,client_id,author_id,day,values_json,created) VALUES(?,?,?,?,?,?)',(uid(),cid,ident,d,json.dumps(cleanvals),now()))
        return {'ok':True}
    if action=='measure_delete':
        check(q(c,'DELETE FROM fc_measurements WHERE id=? AND client_id=? AND author_id=?',(clean(p.get('id'),40),cid,ident)).rowcount==1,'Замер недоступен',404);return {'ok':True}
    if action=='strength_history':
        rows=allrows(c,"SELECT w.day,e.name,e.library_id,e.results FROM fc_exercises e JOIN fc_workouts w ON w.id=e.workout_id WHERE w.client_id=? AND w.status<>'rest' ORDER BY w.day DESC,e.position LIMIT 2000",(cid,)); groups={}
        for r in rows:
            nums=[]
            for x in json.loads(r['results']):
                if not x.get('done'):continue
                try:n=float(str(x.get('weight','')).replace(',','.'))
                except ValueError:continue
                if math.isfinite(n) and 0<=n<=10000:nums.append(n)
            if nums:
                key=r['library_id'] or r['name'].casefold();g=groups.setdefault(key,{'name':r['name'],'points':{}});g['points'][r['day']]=max(max(nums),g['points'].get(r['day'],0))
        return {'items':[{'name':g['name'],'points':[{'day':d,'value':v} for d,v in sorted(g['points'].items())][-60:]} for g in groups.values()]}
    raise APIError('Неизвестное действие',404)

NOTICE_TRANSLATIONS = {'Добавлена тренировка в календарь.': {'en': 'A workout was added to your calendar.', 'ka': 'კალენდარს ვარჯიში დაემატა.', 'uk': 'До календаря додано тренування.'}, 'Запись в зал отменена. Проверьте расписание.': {'en': 'Gym booking cancelled. Check your schedule.', 'ka': 'დარბაზის ჩანაწერი გაუქმდა. შეამოწმეთ განრიგი.', 'uk': 'Запис до залу скасовано. Перевірте розклад.'}, 'Клиент завершил тренировку.': {'en': 'Your client completed a workout.', 'ka': 'კლიენტმა ვარჯიში დაასრულა.', 'uk': 'Клієнт завершив тренування.'}, 'Назначена тренировка по шаблону.': {'en': 'A workout was assigned from a template.', 'ka': 'შაბლონიდან ვარჯიში დაინიშნა.', 'uk': 'Призначено тренування за шаблоном.'}, 'Новое сообщение в STILLMORE.': {'en': 'New message in STILLMORE.', 'ka': 'ახალი შეტყობინება STILLMORE-ში.', 'uk': 'Нове повідомлення у STILLMORE.'}, 'Новый комментарий к тренировке.': {'en': 'New workout comment.', 'ka': 'ახალი კომენტარი ვარჯიშზე.', 'uk': 'Новий коментар до тренування.'}, 'Открыть STILLMORE': {'en': 'Open STILLMORE', 'ka': 'გახსენით STILLMORE', 'uk': 'Відкрити STILLMORE'}, 'Проверьте остаток занятий в абонементе.': {'en': 'Check the sessions remaining on your pass.', 'ka': 'შეამოწმეთ აბონემენტში დარჩენილი სესიები.', 'uk': 'Перевірте залишок занять в абонементі.'}, 'Расписание тренировок обновлено. Откройте STILLMORE.': {'en': 'Workout schedule updated. Open STILLMORE.', 'ka': 'ვარჯიშების განრიგი განახლდა. გახსენით STILLMORE.', 'uk': 'Розклад тренувань оновлено. Відкрийте STILLMORE.'}, 'Сегодня запланирована тренировка.': {'en': 'You have a workout scheduled today.', 'ka': 'დღეს ვარჯიშია დაგეგმილი.', 'uk': 'Сьогодні заплановано тренування.'}, 'Скоро тренировка в зале. Проверьте расписание.': {'en': 'Gym session soon. Check your schedule.', 'ka': 'მალე დარბაზში ვარჯიშია. შეამოწმეთ განრიგი.', 'uk': 'Скоро тренування в залі. Перевірте розклад.'}, 'Тренировочный план обновлён.': {'en': 'Your training plan was updated.', 'ka': 'ვარჯიშის გეგმა განახლდა.', 'uk': 'План тренувань оновлено.'}, 'У клиента скоро закончится или уже закончился абонемент. Проверьте финансы.': {'en': "A client's pass is ending or has ended. Check finances.", 'ka': 'კლიენტის აბონემენტი მალე ამოიწურება ან უკვე ამოიწურა. შეამოწმეთ ფინანსები.', 'uk': 'У клієнта скоро закінчиться або вже закінчився абонемент. Перевірте фінанси.'}, 'Уведомления STILLMORE подключены.': {'en': 'STILLMORE notifications enabled.', 'ka': 'STILLMORE-ის შეტყობინებები ჩართულია.', 'uk': 'Сповіщення STILLMORE підключено.'}}
NOTICE_TRANSLATIONS.update({
    'Тренер написал вам в STILLMORE.': {'en':'Your coach sent you a message in STILLMORE.','ka':'მწვრთნელმა გამოგიგზავნათ შეტყობინება STILLMORE-ში.','uk':'Тренер написав вам у STILLMORE.'},
    'Клиент написал вам в STILLMORE.': {'en':'Your client sent you a message in STILLMORE.','ka':'კლიენტმა გამოგიგზავნათ შეტყობინება STILLMORE-ში.','uk':'Клієнт написав вам у STILLMORE.'},
    'Тренер написал в обсуждении тренировки.': {'en':'Your coach posted in a workout discussion.','ka':'მწვრთნელმა დაწერა ვარჯიშის განხილვაში.','uk':'Тренер написав в обговоренні тренування.'},
    'Клиент написал в обсуждении тренировки.': {'en':'Your client posted in a workout discussion.','ka':'კლიენტმა დაწერა ვარჯიშის განხილვაში.','uk':'Клієнт написав в обговоренні тренування.'},
    'Тренер оставил комментарий к упражнению.': {'en':'Your coach commented on an exercise.','ka':'მწვრთნელმა დატოვა კომენტარი ვარჯიშზე.','uk':'Тренер залишив коментар до вправи.'},
    'Клиент оставил комментарий к упражнению.': {'en':'Your client commented on an exercise.','ka':'კლიენტმა დატოვა კომენტარი ვარჯიშზე.','uk':'Клієнт залишив коментар до вправи.'},
})
LANGUAGES = {'ru','en','ka','uk'}
def user_language(c,ident):
    r=one(c,'SELECT language FROM fc_language_prefs WHERE user_id=?',(ident,))
    return r['language'] if r else 'ru'
def notice_text(body,lang):
    body=body.replace('Fit Calendar Smart','STILLMORE').replace('Fit Calendar','STILLMORE').replace('SETORBIT','STILLMORE')
    return NOTICE_TRANSLATIONS.get(body,{}).get(lang,body)

def notice_account(c,ident):
    # A linked Telegram account can receive service notifications by default.
    # A recorded OFF preference always wins; never deliver to an unlinked local profile.
    r=one(c,"SELECT u.id,u.role,p.enabled,a.telegram_id,pa.enabled AS alias_enabled FROM fc_users u LEFT JOIN fc_notice_prefs p ON p.user_id=u.id LEFT JOIN fc_gym_aliases a ON a.client_id=u.id LEFT JOIN fc_notice_prefs pa ON pa.user_id=a.telegram_id WHERE u.id=?",(ident,))
    if not r:return None,False,False
    recipient=r['telegram_id'] or r['id']
    choice=r['enabled'] if r['enabled'] is not None else r['alias_enabled']
    linked=recipient.isdigit()
    return recipient if linked else None,linked and choice!=0,choice is not None

def enqueue(c,recipient,body,key=None,due=None):
    if not recipient:return
    telegram_id,enabled,_=notice_account(c,recipient)
    if not telegram_id or not enabled:return
    q(c,"INSERT INTO fc_notice_outbox(id,user_id,body,status,due,created) VALUES(?,?,?,'pending',?,?) ON CONFLICT(id) DO NOTHING",(key or uid(),recipient,body,int(time.time()) if due is None else due,now()))

def notice_api(c,action,p,ident):
    if action=='notice_get':
        recipient,enabled,configured=notice_account(c,ident)
        last=one(c,"SELECT status FROM fc_notice_outbox WHERE user_id=? AND status<>'cancelled' ORDER BY created DESC,id DESC LIMIT 1",(ident,))
        test=one(c,'SELECT status FROM fc_notice_outbox WHERE id=? AND user_id=? AND body=?',(clean(p.get('test_id'),100),ident,'Уведомления STILLMORE подключены.')) if p.get('test_id') else None
        return {'enabled':enabled,'configured':configured,'linked':bool(recipient),'last':last['status'] if last else None,'test':test['status'] if test else None}
    if action=='notice_save':
        check(type(p.get('enabled')) is bool,'Некорректное состояние',400)
        en=int(p['enabled']);q(c,'INSERT INTO fc_notice_prefs(user_id,enabled) VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET enabled=excluded.enabled',(ident,en))
        if not en:
            q(c,"UPDATE fc_notice_outbox SET status='cancelled' WHERE user_id=? AND status='pending'",(ident,))
            return {'ok':True}
        # Repeated taps within a short window share one test outbox item.
        key='test:'+ident+':'+str(int(time.time())//30)
        enqueue(c,ident,'Уведомления STILLMORE подключены.',key)
        q(c,"UPDATE fc_notice_outbox SET status='pending',tries=0,due=? WHERE id=? AND user_id=? AND status IN ('failed','cancelled')",(int(time.time()),key,ident))
        r=one(c,'SELECT status FROM fc_notice_outbox WHERE id=? AND user_id=?',(key,ident))
        return {'ok':True,'test_id':key if r else None,'status':r['status'] if r else 'unavailable'}
    raise APIError('Неизвестное действие',404)

def reminder_scan(c):
    local=datetime.now(TZ); day=local.date().isoformat(); minute=local.hour*60+local.minute
    # Only send while the scheduled session is still in the future (one-hour window).
    for r in allrows(c,"SELECT s.id,s.day,s.start_min,s.coach_id,m.client_id FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id WHERE s.day=? AND s.status='planned' AND s.start_min>? AND s.start_min<=?",(day,minute,minute+60)):
        for recipient in (r['client_id'],r['coach_id']):
            enqueue(c,recipient,'Скоро тренировка в зале. Проверьте расписание.',f"gym:{r['id']}:{r['day']}:{r['start_min']}:{recipient}")
    if 480<=minute<720:
        for r in allrows(c,"SELECT w.id,w.client_id FROM fc_workouts w WHERE w.day=? AND w.status='planned' AND NOT EXISTS(SELECT 1 FROM fc_gym_members m WHERE m.workout_id=w.id)",(day,)):
            enqueue(c,r['client_id'],'Сегодня запланирована тренировка.',f"online:{r['id']}:{day}")

def notice_tick(scan=True):
    with db() as c:
        if DSN:
            if not one(c,'SELECT pg_try_advisory_xact_lock(61370402) AS ok')['ok']:return
        else:q(c,'BEGIN IMMEDIATE')
        if scan:reminder_scan(c)
        stamp=int(time.time());r=one(c,"SELECT * FROM fc_notice_outbox WHERE status='pending' AND due<=? ORDER BY CASE WHEN substr(id,1,5)='chat:' OR substr(id,1,8)='comment:' OR substr(id,1,5)='test:' THEN 0 ELSE 1 END,due,created LIMIT 1",(stamp,))
        if not r:return False
        # Lease before outbound request; retry after crash, possible duplicate on ambiguous network failure.
        q(c,'UPDATE fc_notice_outbox SET due=?,tries=tries+1 WHERE id=?',(stamp+120,r['id']))
        lang=user_language(c,r['user_id']);recipient,enabled,_=notice_account(c,r['user_id'])
        valid=True
        if r['id'].startswith('gym:'):
            _,sid,day,minute,_=r['id'].split(':'); local=datetime.now(TZ); sess=one(c,"SELECT id FROM fc_gym_sessions WHERE id=? AND day=? AND start_min=? AND status='planned'",(sid,day,int(minute)))
            valid=bool(sess and day==local.date().isoformat() and int(minute)>local.hour*60+local.minute and one(c,'SELECT s.id FROM fc_gym_sessions s WHERE s.id=? AND (s.coach_id=? OR EXISTS(SELECT 1 FROM fc_gym_members m WHERE m.session_id=s.id AND m.client_id=?))',(sid,r['user_id'],r['user_id'])))
        elif r['id'].startswith('online:'):
            _,wid,day=r['id'].split(':');valid=bool(day==datetime.now(TZ).date().isoformat() and one(c,"SELECT id FROM fc_workouts WHERE id=? AND day=? AND status='planned'",(wid,day)))
        if not valid or not enabled or not recipient:q(c,"UPDATE fc_notice_outbox SET status='cancelled' WHERE id=?",(r['id'],));return True
    status='sent'; retry=None
    try:
        req=Request('https://api.telegram.org/bot'+TOKEN+'/sendMessage',data=json.dumps({'chat_id':recipient,'text':notice_text(r['body'],lang),'reply_markup':{'inline_keyboard':[[{'text':notice_text('Открыть STILLMORE',lang),'url':'https://t.me/FitCalendarSmartBot?startapp'}]]}}).encode(),headers={'Content-Type':'application/json'})
        with urlopen(req,timeout=6) as response:check(json.load(response).get('ok'),'Telegram error')
    except Exception as e:
        if getattr(e,'code',None) in (400,403) or r['tries']>=4:status='failed'
        else:status='pending';retry=int(time.time())+min(1800,60*2**r['tries'])
    with db() as c:q(c,"UPDATE fc_notice_outbox SET status=?,due=? WHERE id=? AND status='pending'",(status,retry or int(time.time()),r['id']))
    return True

_notice_lock=threading.Lock();_notice_started=False
def start_notices():
    global _notice_started
    if DEV or _notice_started:return
    with _notice_lock:
        if _notice_started:return
        def worker():
            next_scan=0
            while True:
                try:
                    scan=time.monotonic()>=next_scan
                    if scan:next_scan=time.monotonic()+30
                    # Drain a small bounded batch instead of waiting eight seconds per item.
                    for i in range(5):
                        if not notice_tick(scan=scan and i==0):break
                except Exception as e:
                    import logging
                    logging.getLogger("fit").warning("Notice worker error: %s",type(e).__name__)
                time.sleep(3)
        threading.Thread(target=worker,daemon=True,name='fit-notices').start();_notice_started=True


def coach_export(c,ident):
    # A private, coach-scoped data export, not an all-database restore image.
    cl="SELECT id FROM fc_users WHERE coach_id=? AND role='client'"
    ws="SELECT id FROM fc_workouts WHERE client_id IN ("+cl+")"
    gs="SELECT id FROM fc_gym_sessions WHERE coach_id=?"
    rules={
        'fc_users':"id=? OR (coach_id=? AND role='client')",
        'fc_client_profiles':'client_id IN ('+cl+')',
        'fc_workouts':'client_id IN ('+cl+')',
        'fc_exercises':'workout_id IN ('+ws+')',
        'fc_messages':'client_id IN ('+cl+')',
        'fc_measurements':'client_id IN ('+cl+')',
        'fc_library':'coach_id=?','fc_templates':'coach_id=?','fc_week_templates':'coach_id=?',
        'fc_gym_sessions':'coach_id=?',
        'fc_gym_members':'session_id IN ('+gs+')',
        'fc_gym_visits':'session_id IN ('+gs+')',
        'fc_gym_passes':'coach_id=?','fc_gym_groups':'coach_id=?',
        'fc_coach_hours':'coach_id=?',
    }
    data={table:allrows(c,'SELECT * FROM '+table+' WHERE '+where,(ident,)*where.count('?')) for table,where in rules.items()}
    return {'format':'fit-calendar-coach-export-v1','created_at':now(),'coach_id':ident,'tables':data}

def send_coach_export(ident, export):
    # Send only to the authenticated trainer's own private bot chat.
    check(bool(TOKEN), 'Отправка файла через Telegram недоступна.', 409)
    boundary='stillmore-'+secrets.token_hex(20)
    filename='stillmore-backup-'+export['created_at'][:10]+'.json'
    payload=json.dumps(export,ensure_ascii=False,indent=2).encode('utf-8')
    check(len(payload)<=49*1024*1024,'Файл слишком большой для отправки в Telegram.',409)
    parts=[]
    for key,value in [('chat_id',ident)]:
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n'.encode('ascii'))
    parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="document"; filename="{filename}"\r\nContent-Type: application/json; charset=utf-8\r\n\r\n'.encode('ascii')+payload+b'\r\n')
    parts.append(f'--{boundary}--\r\n'.encode('ascii'))
    try:
        req=Request('https://api.telegram.org/bot'+TOKEN+'/sendDocument',data=b''.join(parts),headers={'Content-Type':'multipart/form-data; boundary='+boundary})
        with urlopen(req,timeout=25) as response: result=json.load(response)
        if result.get('ok') is not True:raise ValueError('Telegram rejected document')
    except Exception:
        raise APIError('Не удалось отправить файл. Откройте личный чат с ботом, нажмите Start и повторите.',409) from None
    return {'ok':True,'filename':filename,'library_count':sum(e['archived']==0 for e in export['tables']['fc_library'])}

def chat_unread(c,u):
    ident=u['id']
    if u['role']=='coach':
        row=one(c,"SELECT COUNT(*) AS n FROM fc_messages m JOIN fc_users cl ON cl.id=m.client_id WHERE cl.coach_id=? AND cl.role='client' AND m.sender_id<>? AND m.read_at IS NULL",(ident,ident))
    elif u['coach_id']:
        row=one(c,"SELECT COUNT(*) AS n FROM fc_messages WHERE client_id=? AND sender_id<>? AND read_at IS NULL",(ident,ident))
    else:return 0
    return int(row['n'])

# Schedule changes use the same coach transaction lock as writes to workouts.
SHIFT_MAX=366
SHIFT_UNDO_SECONDS=900

def shift_snapshot(c,cid,moves,allow_past=False):
    # Both old and new days are protected, including date-based discussions.
    check(isinstance(moves,list) and 0<len(moves)<=SHIFT_MAX,'Слишком много тренировок для переноса',400)
    ids={m['id'] for m in moves}; sources={m['from'] for m in moves}; dests={m['to'] for m in moves}
    check(len(ids)==len(sources)==len(dests)==len(moves),'Некорректная дата',400)
    today=datetime.now(TZ).date().isoformat()
    allw=allrows(c,'SELECT * FROM fc_workouts WHERE client_id=? ORDER BY day,id',(cid,))
    byid={w['id']:w for w in allw}; byday={w['day']:w for w in allw}
    gym=allrows(c,"""SELECT s.day,m.workout_id FROM fc_gym_members m JOIN fc_gym_sessions s ON s.id=m.session_id
        WHERE m.client_id=? AND (s.status<>'cancelled' OR m.workout_id IS NOT NULL)""",(cid,))
    linked={r['workout_id'] for r in gym if r['workout_id']}
    gymdays={r['day'] for r in gym}
    for m in moves:
        w=byid.get(m['id'])
        check(w and w['day']==m['from'] and w['status'] in ('planned','rest'),'Расписание изменилось. Обновите предпросмотр.',409)
        check(w['id'] not in linked and m['from'] not in gymdays,'Перенесите занятие в разделе «В зале»',409)
        check(allow_past or m['to']>=today,'Выберите сегодняшнюю или будущую дату',400)
        check(m['to'] not in gymdays and (m['to'] not in byday or byday[m['to']]['id'] in ids),'На эту дату уже есть запись: '+m['to'],409)
    marks=','.join('?' for _ in ids)
    ex=allrows(c,'SELECT * FROM fc_exercises WHERE workout_id IN ('+marks+') ORDER BY id',tuple(sorted(ids)))
    changing={m['id'] for m in moves if m['from']!=m['to']}
    for e in ex:
        check(e['workout_id'] not in changing or not any(r.get('done') or r.get('weight') or r.get('reps') for r in json.loads(e['results'])),'Есть записанные результаты',409)
    # Date discussions follow the workout; never merge an unrelated thread.
    messages=[r for r in allrows(c,'SELECT id,day,sender_id,body,created FROM fc_messages WHERE client_id=? AND day<>? ORDER BY id',(cid,'')) if r['day'] in sources|dests]
    for r in messages:
        check(r['day'] in sources,'На новой дате уже есть обсуждение: '+r['day'],409)
    payload=[cid,moves,[byid[i] for i in sorted(ids)],ex,messages]
    return hashlib.sha256(json.dumps(payload,sort_keys=True,ensure_ascii=False).encode()).hexdigest()

def schedule_moves(c,cid,p):
    w=workout(c,{'id':cid},p.get('id'))
    start=dayval(p.get('from_day')); dest=dayval(p.get('day'))
    check(w['day']==start and w['status']=='planned','Расписание изменилось. Обновите предпросмотр.',409)
    mode=p.get('mode');check(mode in ('one','all','repair'),'Некорректный режим переноса',400)
    today=datetime.now(TZ).date().isoformat()
    check(dest>=today,'Выберите сегодняшнюю или будущую дату',400)
    if mode!='repair':check(start!=dest,'Выберите другую дату',400)
    if mode=='all':check(dest>start,'Выберите более позднюю дату',400)
    rows=[w] if mode=='one' else allrows(c,"SELECT * FROM fc_workouts WHERE client_id=? AND day>=? AND status='planned' ORDER BY day",(cid,start))
    check(0<len(rows)<=SHIFT_MAX,'Слишком много тренировок для переноса',400)
    if mode=='one':
        dates=[dest]
    else:
        weekdays=p.get('weekdays')
        check(isinstance(weekdays,list) and 1<=len(weekdays)<=7 and all(type(x) is int and 0<=x<=6 for x in weekdays) and len(set(weekdays))==len(weekdays),'Выберите тренировочные дни',400)
        # Normal move consumes the already agreed future slots, including
        # exceptional holiday dates. Only new slots follow the selected weekdays.
        # Repair deliberately rebuilds the dates and permits explicit corrections.
        explicit=p.get('dates')
        if mode=='repair' and explicit is not None:
            check(isinstance(explicit,list) and len(explicit)==len(rows),'Некорректная дата',400)
            dates=[dayval(x) for x in explicit]
            check(dates[0]==dest and dates==sorted(set(dates)),'Даты должны идти по порядку без повторов',400)
        else:
            check(mode=='repair' or dest in {r['day'] for r in rows} or date.fromisoformat(dest).weekday() in weekdays,'Выберите тренировочный день или существующую дату',400)
            check(mode!='repair' or date.fromisoformat(dest).weekday() in weekdays,'Выберите тренировочный день или существующую дату',400)
            dates=[dest]
            if mode=='all':dates.extend(r['day'] for r in rows if r['day']>dest)
            dates=dates[:len(rows)]
            try:
                cursor=date.fromisoformat(dates[-1])
                while len(dates)<len(rows):
                    cursor+=timedelta(days=1)
                    if cursor.weekday() in weekdays:dates.append(cursor.isoformat())
            except (OverflowError,ValueError):raise APIError('Некорректная дата',400)
    return [{'id':r['id'],'from':r['day'],'to':d,'title':r['title'],'status':r['status']} for r,d in zip(rows,dates)]

def apply_shift(c,cid,moves):
    # Move only after a target date is vacated. A monotonic date mapping has
    # no nontrivial cycles, even when some dates go earlier and others later.
    pending={m['from']:m for m in moves if m['from']!=m['to']}
    while pending:
        ready=[m for m in pending.values() if m['to'] not in pending]
        check(ready,'Даты должны идти по порядку без повторов',409)
        for m in ready:
            check(q(c,'UPDATE fc_workouts SET day=? WHERE id=? AND client_id=? AND day=?',(m['to'],m['id'],cid,m['from'])).rowcount==1,'Расписание изменилось. Обновите предпросмотр.',409)
            q(c,'UPDATE fc_messages SET day=? WHERE client_id=? AND day=?',(m['to'],cid,m['from']))
            q(c,"DELETE FROM fc_notice_outbox WHERE user_id=? AND id=? AND status='pending'",(cid,'online:'+m['id']+':'+m['from']))
            del pending[m['from']]

def shift_api(c,owner,cid,p,action):
    if action=='schedule_shift_undo':
        ticket=p.get('ticket'); signature=p.get('signature')
        check(isinstance(ticket,dict) and isinstance(signature,str),'Отмена недоступна',409)
        raw=json.dumps(ticket,sort_keys=True,ensure_ascii=False,separators=(',',':'))
        check(hmac.compare_digest(sign('schedule-shift:'+raw),signature),'Отмена недоступна',409)
        check(ticket.get('owner')==owner and ticket.get('cid')==cid and time.time()<=ticket.get('expires',0),'Отмена недоступна',409)
        moves=ticket['moves']
        check(shift_snapshot(c,cid,moves,True)==ticket['revision'],'Расписание изменилось. Отмена недоступна.',409)
        apply_shift(c,cid,moves)
        enqueue(c,cid,'Расписание тренировок обновлено. Откройте STILLMORE.')
        return {'day':moves[0]['to'],'count':len(moves)}
    moves=schedule_moves(c,cid,p)
    if p.get('mode')=='repair' and p.get('dates') is None:
        check(action=='schedule_shift_preview','Расписание изменилось. Обновите предпросмотр.',409)
        return {'moves':moves,'revision':None}
    check(any(m['from']!=m['to'] for m in moves),'Даты не изменились',400)
    revision=shift_snapshot(c,cid,moves)
    if action=='schedule_shift_preview':return {'moves':moves,'revision':revision}
    check(p.get('revision')==revision,'Расписание изменилось. Обновите предпросмотр.',409)
    apply_shift(c,cid,moves)
    reverse=[{'id':m['id'],'from':m['to'],'to':m['from']} for m in moves]
    # Undo ticket is signed, limited in time, bound to coach/client and exact post-move state.
    ticket={'owner':owner,'cid':cid,'expires':int(time.time())+SHIFT_UNDO_SECONDS,'moves':reverse,'revision':shift_snapshot(c,cid,reverse,True)}
    raw=json.dumps(ticket,sort_keys=True,ensure_ascii=False,separators=(',',':'))
    enqueue(c,cid,'Расписание тренировок обновлено. Откройте STILLMORE.')
    return {'day':moves[0]['to'],'count':len(moves),'ticket':ticket,'signature':sign('schedule-shift:'+raw)}


def api(action,p,auth):
    with db() as c:
        if action in ('coach_export','coach_export_send','coach_today','week_template_source','week_template_preview','week_template_list','previous_results','gym_previous_results','client_statistics'):
            q(c,'SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY' if DSN else 'BEGIN')
        if action=='login':
            if DEV and p.get('dev') in ('coach','client','other'):
                ident,name={'coach':('9001','Демо-тренер'),'client':('9002','Демо-клиент'),'other':('9003','Другой клиент')}[p['dev']]
            else: ident,name=telegram(p.get('initData',''))
            u=user_for(c,ident,name)
            lang=p.get('language','ru');lang=lang if isinstance(lang,str) and lang in LANGUAGES else 'ru'
            q(c,'INSERT INTO fc_language_prefs(user_id,language) VALUES(?,?) ON CONFLICT(user_id) DO NOTHING',(u['id'],lang))
            return {'token':session(ident),'user':u,'language':user_language(c,u['id'])}
        ident=verify_session(auth); alias=one(c,'SELECT client_id FROM fc_gym_aliases WHERE telegram_id=?',(ident,)); ident=alias['client_id'] if alias else ident; u=one(c,'SELECT * FROM fc_users WHERE id=?',(ident,)); check(u,'Войдите заново',401)
        if u['role']=='coach':check(coach_allowed(c,ident))
        if action in ('coach_export','coach_export_send'):
            check(u['role']=='coach');data=coach_export(c,ident)
            if action=='coach_export_send':return send_coach_export(ident,data)
            return data
        if action=='language_save':
            lang=p.get('language');check(isinstance(lang,str) and lang in LANGUAGES,'Invalid language',400)
            q(c,'INSERT INTO fc_language_prefs(user_id,language) VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET language=excluded.language',(ident,lang));return {'language':lang}
        if action.startswith('owner_'):return owner_api(c,action,p,ident)
        if action.startswith('notice_'):return notice_api(c,action,p,ident)
        if action=='chat_unread':return {'unread':chat_unread(c,u)}
        if action=='coach_today':
            check(u['role']=='coach');return coach_today(c,ident)
        if action=='finance':
            check(u['role']=='coach');return finance(c,ident,monthval(p.get('month'))) 
        if action.startswith('gym_'):
            check(u['role']=='coach');return gym_api(c,action,p,ident)
        if action in ('studio_hours','studio_hours_save','studio_client','studio_client_save','studio_dialogs'):
            check(u['role']=='coach')
            if action=='studio_hours':
                r=one(c,'SELECT hours_json FROM fc_coach_hours WHERE coach_id=?',(ident,))
                return {'hours':json.loads(r['hours_json']) if r else [[480,1260] for _ in range(7)]}
            if action=='studio_hours_save':
                hours=p.get('hours');check(isinstance(hours,list) and len(hours)==7,'Укажите семь дней')
                for h in hours:
                    check(h is None or (isinstance(h,list) and len(h)==2 and all(type(x) is int for x in h) and 0<=h[0]<h[1]<=1440),'Некорректные рабочие часы')
                q(c,'INSERT INTO fc_coach_hours(coach_id,hours_json) VALUES(?,?) ON CONFLICT(coach_id) DO UPDATE SET hours_json=excluded.hours_json',(ident,json.dumps(hours)));return {'ok':True}
            if action=='studio_dialogs':
                return {'items':allrows(c,"""SELECT u.id,COALESCE(NULLIF(p.display_name,''),u.name) AS name,
                  (SELECT COUNT(*) FROM fc_messages m WHERE m.client_id=u.id AND m.sender_id<>? AND m.read_at IS NULL) AS unread,
                  (SELECT body FROM fc_messages m WHERE m.client_id=u.id ORDER BY created DESC,id DESC LIMIT 1) AS last_body,
                  (SELECT created FROM fc_messages m WHERE m.client_id=u.id ORDER BY created DESC,id DESC LIMIT 1) AS last_at
                  FROM fc_users u LEFT JOIN fc_client_profiles p ON p.client_id=u.id WHERE u.coach_id=? AND u.role='client' AND (COALESCE(p.archived,0)=0 OR EXISTS(SELECT 1 FROM fc_messages m WHERE m.client_id=u.id AND m.sender_id<>? AND m.read_at IS NULL)) ORDER BY unread DESC,last_at DESC NULLS LAST,u.name""",(ident,ident,ident))}
            cl=target(c,u,p);cid=cl['id']
            if action=='studio_client_save':
                if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
                else:q(c,'BEGIN IMMEDIATE')
                archived=int(p.get('archived') is True)
                if archived:
                    check(not one(c,"SELECT s.id FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id WHERE s.coach_id=? AND m.client_id=? AND s.status='planned' AND s.day>=?",(ident,cid,datetime.now(TZ).date().isoformat())),'Сначала перенесите или отмените предстоящие записи',409)
                    check(not one(c,"SELECT id FROM fc_workouts WHERE client_id=? AND status='planned' AND day>=?",(cid,datetime.now(TZ).date().isoformat())),'Сначала завершите или отмените предстоящие программы',409)
                q(c,'INSERT INTO fc_client_profiles(client_id,display_name,notes,archived) VALUES(?,?,?,?) ON CONFLICT(client_id) DO UPDATE SET display_name=excluded.display_name,notes=excluded.notes,archived=excluded.archived',(cid,clean(p.get('display_name'),80),clean(p.get('notes'),2000),archived));return {'ok':True}
            meta=one(c,'SELECT * FROM fc_client_profiles WHERE client_id=?',(cid,)) or {'display_name':'','notes':'','archived':0,'workouts_locked':0}
            upcoming=one(c,"SELECT s.day,s.start_min,s.title FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id WHERE s.coach_id=? AND m.client_id=? AND s.status='planned' AND s.day>=? ORDER BY s.day,s.start_min LIMIT 1",(ident,cid,datetime.now(TZ).date().isoformat()))
            return {'profile':meta,'name':cl['name'],'summary':pass_summary(c,ident,cid),'next':upcoming}
        if action=='workout_access':
            cl=target(c,u,p)
            return {'locked':workouts_locked(c,cl['id'])}
        if action=='workout_access_save':
            check(u['role']=='coach');cl=target(c,u,p);check(type(p.get('locked')) is bool,'Некорректное состояние',400)
            if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
            else:q(c,'BEGIN IMMEDIATE')
            locked=int(p['locked'])
            q(c,"INSERT INTO fc_client_profiles(client_id,workouts_locked) VALUES(?,?) ON CONFLICT(client_id) DO UPDATE SET workouts_locked=excluded.workouts_locked",(cl['id'],locked))
            return {'locked':bool(locked)}
        if action=='client_next':
            check(u['role']=='client' and u['coach_id'])
            if workouts_locked(c,ident):return {'next':None,'locked':True}
            today=datetime.now(TZ).date().isoformat()
            w=one(c,"SELECT day,title,status FROM fc_workouts WHERE client_id=? AND status='planned' AND day>=? ORDER BY day LIMIT 1",(ident,today))
            if not w:w=one(c,"SELECT day,title,status FROM fc_workouts WHERE client_id=? AND day=? AND status='done'",(ident,today))
            return {'next':w,'locked':False}
        if action=='my_gym':
            check(u['role']=='client' and u['coach_id']); today=datetime.now(TZ).date().isoformat()
            return {'summary':pass_summary(c,u['coach_id'],ident),'items':allrows(c,"SELECT s.day,s.start_min,s.duration,s.title,s.status FROM fc_gym_sessions s JOIN fc_gym_members m ON m.session_id=s.id WHERE m.client_id=? AND s.coach_id=? AND s.day>=? AND s.status='planned' ORDER BY s.day,s.start_min LIMIT 20",(ident,u['coach_id'],today))}
        if action=='me':
            clients=allrows(c,"SELECT id,COALESCE(NULLIF((SELECT display_name FROM fc_client_profiles p WHERE p.client_id=fc_users.id),''),name) AS name,COALESCE((SELECT archived FROM fc_client_profiles p WHERE p.client_id=fc_users.id),0) AS archived,(SELECT telegram_id FROM fc_gym_aliases a WHERE a.client_id=fc_users.id) AS linked_telegram,(SELECT COUNT(*) FROM fc_messages m WHERE m.client_id=fc_users.id AND m.sender_id<>? AND m.read_at IS NULL) AS unread FROM fc_users WHERE coach_id=? AND role='client' ORDER BY name",(ident,ident)) if u['role']=='coach' else []
            coach=one(c,'SELECT id,name FROM fc_users WHERE id=?',(u['coach_id'],)) if u['coach_id'] else None
            return {'user':u,'clients':clients,'coach':coach,'owner':ident in OWNERS,'language':user_language(c,ident),'unread':sum(int(x['unread']) for x in clients) if u['role']=='coach' else chat_unread(c,u)}
        if action=='invite':
            check(u['role']=='coach')
            for _ in range(12):
                code='FIT-'+''.join(secrets.choice('ABCDEFGHJKLMNPQRSTUVWXYZ23456789') for _ in range(6))
                cur=q(c,'INSERT INTO fc_invites(code,coach_id,label,expires) VALUES(?,?,?,?) ON CONFLICT(code) DO NOTHING',(code,ident,clean(p.get('label'),80),int(time.time())+7*86400))
                if cur.rowcount==1:return {'code':code}
            raise APIError('Не удалось создать код, попробуйте снова',409)
        if action=='join':
            check(u['role']=='client' and not u['coach_id'],'Вы уже подключены к тренеру'); code=required(p.get('code'),100)
            # Count attempts before checking validity, including failed guesses. Persist across restarts.
            stamp=int(time.time()); cutoff=stamp-900
            cur=q(c,'''INSERT INTO fc_invite_attempts(user_id,window_start,attempts) VALUES(?,?,1)
                ON CONFLICT(user_id) DO UPDATE SET
                window_start=CASE WHEN fc_invite_attempts.window_start<=? THEN excluded.window_start ELSE fc_invite_attempts.window_start END,
                attempts=CASE WHEN fc_invite_attempts.window_start<=? THEN 1 ELSE fc_invite_attempts.attempts+1 END
                WHERE fc_invite_attempts.window_start<=? OR fc_invite_attempts.attempts<5''',(ident,stamp,cutoff,cutoff,cutoff))
            allowed=cur.rowcount==1; c.commit()
            check(allowed,'Слишком много попыток. Повторите через 15 минут.',429)
            if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
            else:q(c,'BEGIN IMMEDIATE')
            check(not one(c,'SELECT client_id FROM fc_gym_aliases WHERE telegram_id=?',(ident,)) and not one(c,'SELECT coach_id FROM fc_users WHERE id=? AND coach_id IS NOT NULL',(ident,)),'Вы уже подключены',409)
            normalized=code.upper().replace(' ','')
            # Existing random codes remain case-sensitive; normalize only if no exact match.
            inv=one(c,'SELECT * FROM fc_invites WHERE code=?',(code,))
            if not inv and re.fullmatch(r'FIT-[A-HJ-NP-Z2-9]{6}',normalized):
                code=normalized; inv=one(c,'SELECT * FROM fc_invites WHERE code=?',(code,))
            check(inv and not inv['used_by'] and inv['expires']>=time.time() and coach_allowed(c,inv['coach_id']),'Код недействителен или истёк',400)
            check(q(c,'UPDATE fc_invites SET used_by=? WHERE code=? AND used_by IS NULL AND expires>=?',(ident,code,int(time.time()))).rowcount==1,'Код уже использован',409)
            link=one(c,'SELECT client_id FROM fc_gym_link_invites WHERE code=?',(code,))
            if link:
                target_id=link['client_id'];check(one(c,"SELECT id FROM fc_users WHERE id=? AND coach_id=? AND role='client'",(target_id,inv['coach_id'])),'Профиль недоступен',409)
                check(q(c,'INSERT INTO fc_gym_aliases(telegram_id,client_id) VALUES(?,?) ON CONFLICT DO NOTHING',(ident,target_id)).rowcount==1,'Профиль уже подключён',409)
                q(c,'INSERT INTO fc_language_prefs(user_id,language) VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET language=excluded.language',(target_id,user_language(c,ident)))
                return {'ok':True}
            check(q(c,'UPDATE fc_users SET coach_id=? WHERE id=? AND coach_id IS NULL',(inv['coach_id'],ident)).rowcount==1,'Вы уже подключены',409); return {'ok':True}
        if action.startswith('library_'):
            check(u['role']=='coach')
            if action=='library_list':
                return {'items':allrows(c,'SELECT * FROM fc_library WHERE coach_id=? AND archived=? ORDER BY favorite DESC,name,id',(ident,int(p.get('archived') is True)))}
            if action=='library_save':
                return save_library(c,ident,p)
            if action=='library_favorite':
                e=library_item(c,ident,p.get('id'));q(c,'UPDATE fc_library SET favorite=? WHERE id=?',(int(p.get('favorite') is True),e['id']));return {'ok':True}
            if action=='library_archive':
                if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
                else:q(c,'BEGIN IMMEDIATE')
                e=library_item(c,ident,p.get('id'),True);check(e['archived'] in (0,1),'Упражнение отсутствует в архиве',409);q(c,'UPDATE fc_library SET archived=1 WHERE id=? AND coach_id=?',(e['id'],ident));return {'ok':True}
            if action=='library_restore':
                if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
                else:q(c,'BEGIN IMMEDIATE')
                e=library_item(c,ident,p.get('id'),True);check(e['archived']==1,'Упражнение отсутствует в архиве',409);q(c,'UPDATE fc_library SET archived=0 WHERE id=? AND coach_id=?',(e['id'],ident));return {'ok':True}
            if action=='library_delete':
                if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident,))
                else:q(c,'BEGIN IMMEDIATE')
                e=library_item(c,ident,p.get('id'),True);check(e['archived']==1,'Упражнение отсутствует в архиве',409)
                # Retain identity for historical workouts and template references. State 2 is not shown in either library list.
                linked=bool(one(c,'SELECT id FROM fc_exercises WHERE library_id=? LIMIT 1',(e['id'],)))
                if not linked:
                    linked=any(e['id'] in t['exercises'] for t in allrows(c,'SELECT exercises FROM fc_templates WHERE coach_id=?',(ident,)))
                if not linked:
                    linked=any(e['id'] in t['days_json'] for t in allrows(c,'SELECT days_json FROM fc_week_templates WHERE coach_id=?',(ident,)))
                if linked:q(c,'UPDATE fc_library SET archived=2 WHERE id=? AND coach_id=? AND archived=1',(e['id'],ident))
                else:q(c,'DELETE FROM fc_library WHERE id=? AND coach_id=? AND archived=1',(e['id'],ident))
                return {'ok':True,'retained_for_history':linked}
            raise APIError('Неизвестное действие',404)
        if action.startswith('week_template_'):
            return week_template_api(c,action,p,u)
        if action in ('template_list','template_delete'):
            check(u['role']=='coach')
            if action=='template_list':
                items=allrows(c,'SELECT * FROM fc_templates WHERE coach_id=? ORDER BY created DESC,id',(ident,))
                for t in items: t['exercises']=json.loads(t['exercises'])
                return {'items':items}
            check(q(c,'DELETE FROM fc_templates WHERE id=? AND coach_id=?',(clean(p.get('id'),40),ident)).rowcount==1,'Шаблон не найден',404)
            return {'ok':True}
        client=target(c,u,p); cid=client['id']; coach=u['role']=='coach'
        if action=='achievements':return achievements(c,client)
        if action=='client_statistics':return client_statistics(c,client,p)
        if action.startswith('measure_') or action=='strength_history':return progress_api(c,action,p,u,client)
        if action in ('schedule_shift_preview','schedule_shift_apply','schedule_shift_undo','send','transfer_exercises','week_apply','quick_plan_save','add_exercises','save_workout','move_workout','copy_workout','delete_workout','save_exercise','delete_exercise','save_results','finish','template_apply','move_exercise','exercise_comment'):
            if DSN:q(c,'SELECT id FROM fc_users WHERE id=? FOR UPDATE',(ident if coach else client['coach_id'],))
            else:q(c,'BEGIN IMMEDIATE')
        # All client program access is enforced here after authentication and
        # (for writes) the same coach lock used by the access toggle.
        if not coach and action in ('calendar','day','previous_results','exercise_history','exercise_comment','save_results','finish'):
            locked=workouts_locked(c,cid)
            if locked:
                if action=='calendar':
                    # Only date/status/rating metadata for progress, no IDs or program content.
                    m=monthval(p.get('month'))
                    return {'locked':True,'days':allrows(c,'SELECT day,status,rating FROM fc_workouts WHERE client_id=? AND day LIKE ? ORDER BY day',(cid,m+'%'))}
                if action=='day':return {'locked':True,'workout':None}
                raise APIError(WORKOUT_LOCK_ERROR,403)
        if coach and action in ('schedule_shift_preview','schedule_shift_apply','schedule_shift_undo','transfer_exercises','week_apply','quick_plan_save','add_exercises','save_workout','move_workout','copy_workout','template_apply'):
            check(not one(c,'SELECT client_id FROM fc_client_profiles WHERE client_id=? AND archived=1',(cid,)),'Сначала восстановите клиента из архива',409)
        if action=='transfer_exercises':
            check(coach)
            return transfer_exercises(c,ident,client,p)
        if action in ('week_preview','week_apply'):
            check(coach)
            return copy_week(c,cid,p,action=='week_apply')
        if action=='quick_plan_save':
            check(coach)
            return quick_plan_save(c,ident,client,p)
        if action=='add_exercises':
            check(coach)
            w=workout(c,client,p.get('workout_id'))
            check(w['status']=='planned' and w['day']==dayval(p.get('day')),'Обновите календарь',409)
            items=p.get('items')
            check(isinstance(items,list) and items and all(isinstance(x,dict) for x in items),'Заполните обязательное поле',400)
            lids=[required(x.get('library_id'),40) for x in items]
            check(len(set(lids))==len(lids),'Упражнение выбрано дважды',400)
            batch=p.get('batch')
            check(isinstance(batch,str) and re.fullmatch('[a-f0-9]{32}',batch),'Некорректный запрос',400)
            # Stable exercise IDs make retries safe even when the first response was lost.
            ids=[uuid.uuid5(uuid.NAMESPACE_URL,'stillmore:'+w['id']+':'+batch+':'+str(i)).hex for i in range(len(items))]
            existing=allrows(c,'SELECT id,position,library_id FROM fc_exercises WHERE workout_id=? ORDER BY position,id',(w['id'],))
            by_id={r['id']:r for r in existing}
            if any(eid in by_id for eid in ids):
                check(all(by_id.get(eid,{}).get('library_id')==lid for eid,lid in zip(ids,lids)),'Обновите календарь',409)
                return {'ok':True,'ids':ids,'replayed':True}
            check(p.get('before')==[r['id'] for r in existing],'Обновите календарь',409)
            lib={}
            for offset in range(0,len(lids),300):
                part=lids[offset:offset+300]
                marks=','.join('?' for _ in part)
                lib.update({r['id']:r for r in allrows(c,'SELECT * FROM fc_library WHERE coach_id=? AND archived=0 AND id IN ('+marks+')',(ident,*part))})
            check(len(lib)==len(lids),'Упражнение библиотеки не найдено',404)
            start=existing[-1]['position'] if existing else 0
            rows=[]
            for i,(x,lid) in enumerate(zip(items,lids)):
                src=lib[lid]
                count=number(str(x.get('sets',src['sets'])),1,30,'Подходы: 1–30')
                rest=number(str(x.get('rest_seconds',src['rest_seconds'])),0,600,'Отдых: 0–600 секунд')
                plan=x.get('set_plan',[])
                encoded=encode_plan(plan,count)
                first=plan[0] if plan else x
                reps=required(first.get('reps',src['reps']),40)
                weight=clean(first.get('weight'),40)
                rows.append((ids[i],w['id'],start+i+1,src['name'],count,reps,weight,src['video'],src['notes'],lid,rest,encoded))
            sql="INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'[]')"
            cur=c.cursor()
            try:cur.executemany(sql.replace('?','%s') if DSN else sql,rows)
            finally:cur.close()
            return {'ok':True,'ids':ids}
        if action=='template_save':
            check(coach); w=workout(c,client,p.get('workout_id')); ex=pack(c,w)['exercises']
            check(w['status']!='rest' and ex,'Добавьте упражнения в тренировку',400)
            title=required(p.get('title'),120)
            fields=('position','name','sets','reps','weight','video','notes','library_id','rest_seconds','set_plan')
            data=[{k:e[k] for k in fields} for e in ex]
            tid=uid();q(c,'INSERT INTO fc_templates(id,coach_id,title,notes,exercises,created) VALUES(?,?,?,?,?,?)',(tid,ident,title,w['notes'],json.dumps(data,ensure_ascii=False),now()))
            return {'id':tid}
        if action=='template_apply':
            check(coach); t=one(c,'SELECT * FROM fc_templates WHERE id=? AND coach_id=?',(clean(p.get('id'),40),ident));check(t,'Шаблон не найден',404)
            d=dayval(p.get('day')); existing=one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,d))
            if existing:
                check(p.get('gym_fill') is True and existing['status']=='planned' and gym_permission(c,ident,existing) and not pack(c,existing)['exercises'],'На эту дату уже есть запись',409);wid=existing['id'];q(c,'UPDATE fc_workouts SET title=?,notes=? WHERE id=?',(t['title'],t['notes'],wid))
            else:
                wid=uid();q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,'planned','')",(wid,cid,d,t['title'],t['notes']))
            for e in json.loads(t['exercises']):
                if e['library_id']: library_item(c,ident,e['library_id'],True)
                q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),wid,*[e[k] for k in ('position','name','sets','reps')],'' if p.get('omit_weight') is True else e['weight'],*[e[k] for k in ('video','notes','library_id','rest_seconds')],encode_plan(e.get('set_plan',[]),e['sets'],p.get('omit_weight') is True)))
            enqueue(c,cid,'Назначена тренировка по шаблону.')
            return {'id':wid}
        if action=='move_exercise':
            check(coach);w=workout(c,client,p.get('workout_id'));check(w['status']=='planned','Тренировка закрыта',409)
            es=pack(c,w)['exercises'];eid=clean(p.get('id'),40);idx=next((i for i,e in enumerate(es) if e['id']==eid),-1);check(idx>=0,'Упражнение не найдено',404)
            delta=number(p.get('delta'),-1,1,'Некорректное направление');other=idx+delta
            if delta and 0<=other<len(es):
                es[idx],es[other]=es[other],es[idx]
                for i,e in enumerate(es):q(c,'UPDATE fc_exercises SET position=? WHERE id=? AND workout_id=?',(i+1,e['id'],w['id']))
            return {'ok':True}
        if action=='previous_results':
            w=workout(c,client,p.get('workout_id'))
            return {'items':previous_results(c,w)}
        if action=='exercise_history':
            lid=required(p.get('library_id'),40); owner=ident if coach else client['coach_id']
            library_item(c,owner,lid,True)
            before=dayval(p.get('before')); op='<=' if p.get('include_selected') is True else '<'
            rows=allrows(c,"SELECT w.day,e.results,e.client_comment,e.coach_reply FROM fc_exercises e JOIN fc_workouts w ON w.id=e.workout_id WHERE w.client_id=? AND e.library_id=? AND w.day"+op+"? AND w.status<>'rest' ORDER BY w.day DESC,e.position DESC,e.id DESC LIMIT 200",(cid,lid,before))
            history=[]
            for r in rows:
                r['results']=[{**x,'set_number':i+1} for i,x in enumerate(json.loads(r['results'])) if x.get('done')]
                if r['results']:history.append(r)
                if len(history)>=12:break
            return {'history':history}
        if action=='exercise_comment':
            w=workout(c,client,p.get('workout_id')); e=one(c,'SELECT id,client_comment,coach_reply FROM fc_exercises WHERE id=? AND workout_id=?',(clean(p.get('id'),40),w['id']));check(e,'Упражнение не найдено',404)
            col='coach_reply' if coach else 'client_comment';body=clean(p.get('body'),2000)
            if body!=e[col]:
                q(c,f'UPDATE fc_exercises SET {col}=? WHERE id=?',(body,e['id']))
                if body:enqueue(c,cid if coach else client['coach_id'],'Тренер оставил комментарий к упражнению.' if coach else 'Клиент оставил комментарий к упражнению.','comment:'+uid())
            return {'ok':True}
        if action=='calendar':
            m=monthval(p.get('month')); return {'locked':False,'days':allrows(c,'SELECT id,day,title,status,rating FROM fc_workouts WHERE client_id=? AND day LIKE ? ORDER BY day',(cid,m+'%'))}
        if action=='day':
            plan=pack(c,one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,dayval(p.get('day')))))
            if coach and plan:
                plan['revision']=plan_revision(plan)
                plan['linked_gym']=bool(one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(plan['id'],)))
            return {'locked':False,'workout':plan}
        if action=='save_workout':
            check(coach); d=dayval(p.get('day')); title=required(p.get('title'),120); notes=clean(p.get('notes'),2000); status=p.get('status','planned'); check(status in ('planned','rest'),'Некорректный тип',400)
            old=one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,d)); wid=old['id'] if old else uid()
            if old: check(status!='rest' or not gym_has_results(c,old['id']) and not one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(old['id'],)),'Программа в зале или с результатами',409); check(old['status']!='done','Завершённую тренировку нельзя менять',409); q(c,'UPDATE fc_workouts SET title=?,notes=?,status=? WHERE id=?',(title,notes,status,wid))
            else:q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,?, '')",(wid,cid,d,title,notes,status))
            enqueue(c,cid,'Тренировочный план обновлён.')
            return {'id':wid}
        if action in ('schedule_shift_preview','schedule_shift_apply','schedule_shift_undo'):
            check(coach)
            return shift_api(c,ident,cid,p,action)
        if action=='move_workout':
            check(coach)
            w=workout(c,client,p.get('id'))
            dest=dayval(p.get('day'))
            check(w['status']=='planned' and w['day']==dayval(p.get('from_day')),'Обновите календарь',409)
            check(dest!=w['day'],'Выберите другую дату',400)
            check(not one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(w['id'],)),'Перенесите занятие в разделе «В зале»',409)
            check(not one(c,'SELECT id FROM fc_workouts WHERE client_id=? AND day=?',(cid,dest)),'На эту дату уже есть запись',409)
            check(not one(c,"SELECT s.id FROM fc_gym_sessions s JOIN fc_gym_members m ON s.id=m.session_id WHERE m.client_id=? AND s.day=? AND s.status<>'cancelled'",(cid,dest)),'На эту дату уже есть запись',409)
            for ex in allrows(c,'SELECT results FROM fc_exercises WHERE workout_id=?',(w['id'],)):
                check(not any(r.get('done') or r.get('weight') or r.get('reps') for r in json.loads(ex['results'])),'Есть записанные результаты',409)
            q(c,'UPDATE fc_workouts SET day=? WHERE id=? AND client_id=?',(dest,w['id'],cid))
            label={'ru':'Тренировка перенесена','en':'Workout rescheduled','ka':'ვარჯიში გადატანილია','uk':'Тренування перенесено'}[user_language(c,cid)]
            enqueue(c,cid,label+' · '+date.fromisoformat(w['day']).strftime('%d.%m.%Y')+' → '+date.fromisoformat(dest).strftime('%d.%m.%Y'))
            return {'id':w['id'],'day':dest}
        if action=='copy_workout':
            check(coach); w=workout(c,client,p.get('id')); d=dayval(p.get('day')); check(not one(c,'SELECT id FROM fc_workouts WHERE client_id=? AND day=?',(cid,d)),'На эту дату уже есть запись',409); wid=uid()
            q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,?, '')",(wid,cid,d,w['title'],w['notes'],'rest' if w['status']=='rest' else 'planned'))
            for e in pack(c,w)['exercises']: q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),wid,e['position'],e['name'],e['sets'],e['reps'],e['weight'],e['video'],e['notes'],e['library_id'],e['rest_seconds'],encode_plan(e['set_plan'],e['sets'])))
            enqueue(c,cid,'Добавлена тренировка в календарь.')
            return {'id':wid}
        if action=='delete_workout':
            check(coach); w=workout(c,client,p.get('id')); check(w['status']!='done','Нельзя удалить завершённую тренировку',409); check(not one(c,'SELECT session_id FROM fc_gym_members WHERE workout_id=?',(w['id'],)),'Сначала отсоедините программу от записи в зале',409); check(not gym_has_results(c,w['id']) or w['status']=='rest','Есть записанные результаты',409); q(c,'DELETE FROM fc_workouts WHERE id=?',(w['id'],)); return {'ok':True}
        if action in ('save_exercise','delete_exercise','save_results'):
            w=workout(c,client,p.get('workout_id')); check(w['status']=='planned','Тренировка закрыта или это день отдыха',409)
            eid=clean(p.get('id'),40); e=one(c,'SELECT * FROM fc_exercises WHERE id=? AND workout_id=?',(eid,w['id'])) if eid else None
            if eid:check(e,'Упражнение не найдено',404)
            if action=='save_exercise':
                check(coach); name=required(p.get('name'),120)
                try: sets=int(p.get('sets',3))
                except (ValueError,TypeError): raise APIError('Некорректное число подходов')
                check(1<=sets<=30,'Количество подходов: 1–30',400); vals=(name,sets,required(p.get('reps'),40),clean(p.get('weight'),40),video(p.get('video')),clean(p.get('notes'),1000))
                lid=e['library_id'] if e else clean(p.get('library_id'),40) or None
                if lid: library_item(c,ident,lid,include_archived=bool(e))
                rest=number(p.get('rest_seconds',e['rest_seconds'] if e else 90),0,600,'Отдых: 0–600 секунд')
                plan=encode_plan(p.get('set_plan',json.loads(e['set_plan']) if e else []),sets)
                if e:
                    check(not json.loads(e['results']) or sets==e['sets'],'Нельзя изменить число подходов после записи результата',409)
                    q(c,'UPDATE fc_exercises SET name=?,sets=?,reps=?,weight=?,video=?,notes=?,rest_seconds=?,set_plan=? WHERE id=?',(*vals,rest,plan,eid))
                else:
                    pos=one(c,'SELECT COALESCE(MAX(position),0)+1 AS n FROM fc_exercises WHERE workout_id=?',(w['id'],))['n']; q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,set_plan,results) VALUES(?,?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),w['id'],pos,*vals,lid,rest,plan))
            elif action=='delete_exercise': check(coach and e); check(not json.loads(e['results']),'Есть результаты упражнения',409); q(c,'DELETE FROM fc_exercises WHERE id=?',(eid,))
            else:
                check(e and (not coach or gym_permission(c,ident,w))); rs=p.get('results'); check(isinstance(rs,list) and len(rs)==e['sets'] and all(isinstance(x,dict) for x in rs),'Некорректные подходы',400)
                rs=[{'weight':clean(x.get('weight'),30),'reps':clean(x.get('reps'),30),'done':x.get('done') is True} for x in rs]
                current=json.loads(e['results'])
                if 'expected' in p:
                    if not any(r['done'] or r['weight'] or r['reps'] for r in rs): rs=[]
                    check(w['day']==dayval(p.get('day')),'Обновите календарь',409)
                    check(current==p['expected'] or current==rs,'Результаты изменились на другом устройстве. Обновите страницу.',409)
                if rs!=current:
                    q(c,'UPDATE fc_exercises SET results=? WHERE id=?',(json.dumps(rs,ensure_ascii=False),eid))
                return {'ok':True,'results':rs}
            return {'ok':True}
        if action=='finish':
            w=workout(c,client,p.get('id')); check(not coach or gym_permission(c,ident,w)); check(w['status']=='planned','Тренировка недоступна',409); ex=pack(c,w)['exercises']; check(ex and any(r.get('done') for e in ex for r in e['results']),'Отметьте хотя бы один выполненный подход',400)
            if 'expected_results' in p:
                check(p['expected_results']=={item['id']:item['results'] for item in ex},'Результаты изменились на другом устройстве. Обновите страницу.',409)
            try: rating=int(p.get('rating',0))
            except (ValueError,TypeError):raise APIError('Выберите оценку')
            check(1<=rating<=5,'Выберите оценку 1–5',400); q(c,"UPDATE fc_workouts SET status='done',rating=?,feedback=? WHERE id=?",(rating,clean(p.get('feedback'),2000),w['id']));
            if not coach:enqueue(c,client['coach_id'],'Клиент завершил тренировку.')
            return {'ok':True}
        if action=='messages':
            d=dayval(p['day']) if p.get('day') else ''; args=(cid,d) if d else (cid,); cond='client_id=?'+(' AND day=?' if d else '')
            rows=allrows(c,'SELECT * FROM fc_messages WHERE '+cond+' ORDER BY created DESC,id DESC LIMIT 100',args)
            # A message arriving after the snapshot must remain unread.
            if rows:
                newest=rows[0]
                q(c,'UPDATE fc_messages SET read_at=? WHERE '+cond+' AND sender_id<>? AND read_at IS NULL AND (created<? OR (created=? AND id<=?))',(now(),*args,ident,newest['created'],newest['created'],newest['id']))
            return {'messages':rows[::-1],'unread':chat_unread(c,u)}
        if action=='send':
            d=dayval(p['day']) if p.get('day') else ''; body=required(p.get('body'),3000)
            rid=p.get('request_id');check(rid is None or isinstance(rid,str) and bool(re.fullmatch(r'[0-9a-f]{32}',rid)),'Некорректное сообщение',400)
            mid=hashlib.sha256((ident+':'+cid+':'+d+':'+rid).encode()).hexdigest()[:32] if rid else uid()
            inserted=q(c,'INSERT INTO fc_messages(id,client_id,sender_id,day,body,created) VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING',(mid,cid,ident,d,body,now())).rowcount
            if inserted:
                label=('Тренер написал в обсуждении тренировки.' if coach else 'Клиент написал в обсуждении тренировки.') if d else ('Тренер написал вам в STILLMORE.' if coach else 'Клиент написал вам в STILLMORE.')
                enqueue(c,cid if coach else client['coach_id'],label,'chat:'+mid)
            else:
                old=one(c,'SELECT client_id,sender_id,day,body FROM fc_messages WHERE id=?',(mid,))
                check(old and (old['client_id'],old['sender_id'],old['day'],old['body'])==(cid,ident,d,body),'Сообщение изменилось',409)
            return {'ok':True}
        raise APIError('Неизвестное действие',404)

_html_lock=threading.Lock()
_html_cache=None

def html_assets():
    global _html_cache
    if _html_cache is None:
        with _html_lock:
            if _html_cache is None:
                raw=(ROOT/'index.html').read_bytes()
                _html_cache=(raw,gzip.compress(raw,compresslevel=6,mtime=0))
    return _html_cache

def accepts_gzip(value):
    for part in value.lower().split(','):
        enc,*params=part.strip().split(';')
        if enc.strip()=='gzip':
            try:return all(float(p.strip().split('=',1)[1])>0 for p in params if p.strip().startswith('q='))
            except (ValueError,IndexError):return False
    return False

def application(environ,start_response):
    start_notices()
    path=environ.get('PATH_INFO','/'); method=environ.get('REQUEST_METHOD','GET'); status=200
    headers=[('X-Content-Type-Options','nosniff'),('Referrer-Policy','no-referrer'),('Cache-Control','no-store'),('Permissions-Policy','camera=(), microphone=(), geolocation=()'),('Content-Security-Policy',"default-src 'self'; script-src 'self' 'unsafe-inline' https://telegram.org; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob: https://i.ytimg.com; connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'")]
    try:
        if method=='GET' and path=='/':
            raw,compressed=html_assets();headers.extend([('Content-Type','text/html; charset=utf-8'),('Vary','Accept-Encoding')]);data=raw
            if accepts_gzip(environ.get('HTTP_ACCEPT_ENCODING','')):data=compressed;headers.append(('Content-Encoding','gzip'))
        elif method=='GET' and path=='/health': data=b'{"ok":true}';headers.append(('Content-Type','application/json'))
        elif method=='POST' and re.fullmatch(r'/api/[a-z_]+',path):
            try:length=int(environ.get('CONTENT_LENGTH') or 0)
            except (ValueError,TypeError):raise APIError('Некорректный запрос',400)
            check(0<length<=100000,'Некорректный запрос',400)
            try:p=json.loads(environ['wsgi.input'].read(length)); check(isinstance(p,dict),'Некорректный запрос',400)
            except (ValueError,UnicodeError):raise APIError('Некорректный JSON')
            action=path.rsplit('/',1)[-1];auth=environ.get('HTTP_AUTHORIZATION','');check(action=='login' or auth.startswith('Bearer '),'Войдите через Telegram',401)
            data=json.dumps(api(action,p,auth.removeprefix('Bearer ')),ensure_ascii=False).encode();headers.append(('Content-Type','application/json; charset=utf-8'))
        else:raise APIError('Не найдено',404)
    except APIError as e: status=e.status; data=json.dumps({'error':e.msg},ensure_ascii=False).encode(); headers.append(('Content-Type','application/json; charset=utf-8'))
    except Exception as e:
        import logging;logging.getLogger("fit").error("Unhandled API error: %s",type(e).__name__); status=500;data=b'{"error":"Server error"}';headers.append(('Content-Type','application/json'))
    start_response(f'{status} '+{200:'OK',400:'Bad Request',401:'Unauthorized',403:'Forbidden',404:'Not Found',409:'Conflict',429:'Too Many Requests',500:'Internal Server Error'}.get(status,'Error'),headers+[('Content-Length',str(len(data)))]); return [data]
if __name__=='__main__':
    from wsgiref.simple_server import make_server
    make_server('127.0.0.1' if DEV else '0.0.0.0',int(os.getenv('PORT','8000')),application).serve_forever()
