"""Fit Calendar Smart: same-origin WSGI API, Telegram auth, private coach/client data."""
import os, json, hmac, hashlib, secrets, time, re, uuid, sqlite3
from datetime import datetime, date, timezone
from urllib.parse import parse_qsl, urlparse
from pathlib import Path
from contextlib import contextmanager

DEV = os.getenv('FIT_DEV') == '1'
TOKEN = os.getenv('TELEGRAM_BOT_TOKEN','')
SECRET = os.getenv('SESSION_SECRET','') or (secrets.token_hex(32) if DEV else '')
DSN = os.getenv('DATABASE_URL','')
COACHES = {x.strip() for x in os.getenv('COACH_TELEGRAM_IDS','').split(',') if x.strip()}
ROOT = Path(__file__).resolve().parent
if not DEV and (not TOKEN or len(SECRET)<32 or not DSN or not COACHES):
    raise RuntimeError('Set TELEGRAM_BOT_TOKEN, SESSION_SECRET (32+ chars), DATABASE_URL and COACH_TELEGRAM_IDS')
if DSN:
    import psycopg
    from psycopg.rows import dict_row

SCHEMA = [
'''CREATE TABLE IF NOT EXISTS fc_users (id TEXT PRIMARY KEY, name TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('coach','client')), coach_id TEXT REFERENCES fc_users(id))''',
'''CREATE TABLE IF NOT EXISTS fc_invites (code TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), label TEXT NOT NULL, expires BIGINT NOT NULL, used_by TEXT REFERENCES fc_users(id))''',
'''CREATE TABLE IF NOT EXISTS fc_workouts (id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES fc_users(id), day TEXT NOT NULL, title TEXT NOT NULL, notes TEXT NOT NULL, status TEXT NOT NULL, rating INTEGER, feedback TEXT NOT NULL, UNIQUE(client_id,day))''',
'''CREATE TABLE IF NOT EXISTS fc_exercises (id TEXT PRIMARY KEY, workout_id TEXT NOT NULL REFERENCES fc_workouts(id) ON DELETE CASCADE, position INTEGER NOT NULL, name TEXT NOT NULL, sets INTEGER NOT NULL, reps TEXT NOT NULL, weight TEXT NOT NULL, video TEXT NOT NULL, notes TEXT NOT NULL, results TEXT NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_messages (id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES fc_users(id), sender_id TEXT NOT NULL REFERENCES fc_users(id), day TEXT NOT NULL, body TEXT NOT NULL, created TEXT NOT NULL, read_at TEXT)''',
'''CREATE TABLE IF NOT EXISTS fc_invite_attempts (user_id TEXT PRIMARY KEY REFERENCES fc_users(id), window_start BIGINT NOT NULL, attempts INTEGER NOT NULL)''',
'''CREATE TABLE IF NOT EXISTS fc_library (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), name TEXT NOT NULL, category TEXT NOT NULL, equipment TEXT NOT NULL, video TEXT NOT NULL, notes TEXT NOT NULL, sets INTEGER NOT NULL, reps TEXT NOT NULL, rest_seconds INTEGER NOT NULL, favorite INTEGER NOT NULL DEFAULT 0, archived INTEGER NOT NULL DEFAULT 0)''',
'''CREATE TABLE IF NOT EXISTS fc_templates (id TEXT PRIMARY KEY, coach_id TEXT NOT NULL REFERENCES fc_users(id), title TEXT NOT NULL, notes TEXT NOT NULL, exercises TEXT NOT NULL, created TEXT NOT NULL)''',
'''CREATE INDEX IF NOT EXISTS fc_templates_coach ON fc_templates(coach_id,created)''',
'''CREATE INDEX IF NOT EXISTS fc_library_coach ON fc_library(coach_id, archived, name)''',
'''CREATE INDEX IF NOT EXISTS fc_messages_client ON fc_messages(client_id, created)''',
'''CREATE INDEX IF NOT EXISTS fc_users_coach ON fc_users(coach_id)''',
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
def init():
    with db() as c:
        for s in SCHEMA: q(c,s)
        # Additive migration: existing exercises, results and invites are retained.
        for col, spec in [('library_id','TEXT REFERENCES fc_library(id)'),('rest_seconds','INTEGER NOT NULL DEFAULT 90'),('client_comment',"TEXT NOT NULL DEFAULT ''"),('coach_reply',"TEXT NOT NULL DEFAULT ''")]:
            if DSN:
                q(c,f'ALTER TABLE fc_exercises ADD COLUMN IF NOT EXISTS {col} {spec}')
            elif col not in {r['name'] for r in allrows(c,'PRAGMA table_info(fc_exercises)')}:
                q(c,f'ALTER TABLE fc_exercises ADD COLUMN {col} {spec}')
        q(c,'CREATE INDEX IF NOT EXISTS fc_exercises_library ON fc_exercises(library_id,workout_id)')
        if DSN:
            # The API uses the table owner. Do not expose fitness data to Supabase anon/authenticated roles.
            for table in ('fc_users','fc_invites','fc_workouts','fc_exercises','fc_messages','fc_invite_attempts','fc_library','fc_templates'):
                q(c, f'ALTER TABLE {table} ENABLE ROW LEVEL SECURITY')
                q(c, f'REVOKE ALL ON TABLE {table} FROM PUBLIC')
                for role in ('anon','authenticated'):
                    if one(c,'SELECT rolname FROM pg_roles WHERE rolname=?',(role,)):
                        q(c, f'REVOKE ALL ON TABLE {table} FROM {role}')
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
        u,exp,mac=s.split('.'); check(hmac.compare_digest(mac,sign(u+'.'+exp)) and int(exp)>time.time(),'Сессия истекла, откройте приложение заново',401); return u
    except (ValueError,AttributeError): raise APIError('Войдите через Telegram',401)
def telegram(raw):
    check(isinstance(raw,str) and len(raw)<16000,'Некорректные данные Telegram',401)
    pairs=parse_qsl(raw,keep_blank_values=True); d=dict(pairs)
    check(len(d)==len(pairs),'Некорректные данные Telegram',401)
    mac=d.pop('hash',''); data='\n'.join(f'{k}={v}' for k,v in sorted(d.items()))
    key=hmac.new(b'WebAppData',TOKEN.encode(),hashlib.sha256).digest()
    check(hmac.compare_digest(mac,hmac.new(key,data.encode(),hashlib.sha256).hexdigest()),'Не удалось проверить Telegram',401)
    try:
        t=int(d['auth_date']); u=json.loads(d['user']); ident=str(int(u['id'])); name=clean(' '.join([u.get('first_name',''),u.get('last_name','')]),80)
    except (ValueError,KeyError,TypeError): raise APIError('Некорректный профиль Telegram',401)
    check(-60<=time.time()-t<=3600,'Откройте Mini App заново в Telegram',401)
    return ident,name or 'Пользователь'
def user_for(c,ident,name):
    u=one(c,'SELECT * FROM fc_users WHERE id=?',(ident,))
    if not u:
        role='coach' if ident in COACHES or (DEV and ident=='9001') else 'client'
        q(c,'INSERT INTO fc_users(id,name,role) VALUES(?,?,?) ON CONFLICT(id) DO NOTHING',(ident,name,role))
    q(c,'UPDATE fc_users SET name=? WHERE id=?',(name,ident))
    u=one(c,'SELECT * FROM fc_users WHERE id=?',(ident,))
    if u['role']=='coach': check(ident in COACHES or (DEV and ident=='9001'),'Доступ тренера отключён')
    return u
def target(c,u,p):
    if u['role']=='coach':
        client=one(c,"SELECT * FROM fc_users WHERE id=? AND role='client' AND coach_id=?",(clean(p.get('client_id'),40),u['id']))
    else: client=u if u['coach_id'] else None
    check(client,'Сначала выберите клиента или подключите тренера'); return client

def workout(c,client,ident):
    w=one(c,'SELECT * FROM fc_workouts WHERE id=? AND client_id=?',(clean(ident,40),client['id'])); check(w,'Тренировка не найдена',404); return w

def pack(c,w):
    if not w:return None
    ex=allrows(c,'SELECT * FROM fc_exercises WHERE workout_id=? ORDER BY position,id',(w['id'],))
    for e in ex: e['results']=json.loads(e['results'])
    return {**w,'exercises':ex}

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

def api(action,p,auth):
    with db() as c:
        if action=='login':
            if DEV and p.get('dev') in ('coach','client','other'):
                ident,name={'coach':('9001','Демо-тренер'),'client':('9002','Демо-клиент'),'other':('9003','Другой клиент')}[p['dev']]
            else: ident,name=telegram(p.get('initData',''))
            u=user_for(c,ident,name); return {'token':session(ident),'user':u}
        ident=verify_session(auth); u=one(c,'SELECT * FROM fc_users WHERE id=?',(ident,)); check(u,'Войдите заново',401)
        if u['role']=='coach':check(ident in COACHES or (DEV and ident=='9001'))
        if action=='me':
            clients=allrows(c,"SELECT id,name,(SELECT COUNT(*) FROM fc_messages m WHERE m.client_id=fc_users.id AND m.sender_id<>? AND m.read_at IS NULL) AS unread FROM fc_users WHERE coach_id=? AND role='client' ORDER BY name",(ident,ident)) if u['role']=='coach' else []
            coach=one(c,'SELECT id,name FROM fc_users WHERE id=?',(u['coach_id'],)) if u['coach_id'] else None
            return {'user':u,'clients':clients,'coach':coach}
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
            normalized=code.upper().replace(' ','')
            # Existing random codes remain case-sensitive; normalize only if no exact match.
            inv=one(c,'SELECT * FROM fc_invites WHERE code=?',(code,))
            if not inv and re.fullmatch(r'FIT-[A-HJ-NP-Z2-9]{6}',normalized):
                code=normalized; inv=one(c,'SELECT * FROM fc_invites WHERE code=?',(code,))
            check(inv and not inv['used_by'] and inv['expires']>=time.time(),'Код недействителен или истёк',400)
            check(q(c,'UPDATE fc_invites SET used_by=? WHERE code=? AND used_by IS NULL AND expires>=?',(ident,code,int(time.time()))).rowcount==1,'Код уже использован',409)
            check(q(c,'UPDATE fc_users SET coach_id=? WHERE id=? AND coach_id IS NULL',(inv['coach_id'],ident)).rowcount==1,'Вы уже подключены',409); return {'ok':True}
        if action.startswith('library_'):
            check(u['role']=='coach')
            if action=='library_list':
                return {'items':allrows(c,'SELECT * FROM fc_library WHERE coach_id=? AND archived=0 ORDER BY favorite DESC,name,id',(ident,))}
            if action=='library_save':
                lid=clean(p.get('id'),40)
                if lid: library_item(c,ident,lid)
                vals=(required(p.get('name'),120),required(p.get('category'),80),clean(p.get('equipment'),80),video(p.get('video')),clean(p.get('notes'),1000),number(p.get('sets',3),1,30,'Подходы: 1–30'),required(p.get('reps'),40),number(p.get('rest_seconds',90),0,600,'Отдых: 0–600 секунд'))
                if lid:q(c,'UPDATE fc_library SET name=?,category=?,equipment=?,video=?,notes=?,sets=?,reps=?,rest_seconds=? WHERE id=? AND coach_id=?',(*vals,lid,ident))
                else:
                    lid=uid();q(c,'INSERT INTO fc_library(id,coach_id,name,category,equipment,video,notes,sets,reps,rest_seconds) VALUES(?,?,?,?,?,?,?,?,?,?)',(lid,ident,*vals))
                return {'id':lid}
            if action=='library_favorite':
                e=library_item(c,ident,p.get('id'));q(c,'UPDATE fc_library SET favorite=? WHERE id=?',(int(p.get('favorite') is True),e['id']));return {'ok':True}
            if action=='library_archive':
                e=library_item(c,ident,p.get('id'));q(c,'UPDATE fc_library SET archived=1 WHERE id=?',(e['id'],));return {'ok':True}
            raise APIError('Неизвестное действие',404)
        if action in ('template_list','template_delete'):
            check(u['role']=='coach')
            if action=='template_list':
                items=allrows(c,'SELECT * FROM fc_templates WHERE coach_id=? ORDER BY created DESC,id',(ident,))
                for t in items: t['exercises']=json.loads(t['exercises'])
                return {'items':items}
            check(q(c,'DELETE FROM fc_templates WHERE id=? AND coach_id=?',(clean(p.get('id'),40),ident)).rowcount==1,'Шаблон не найден',404)
            return {'ok':True}
        client=target(c,u,p); cid=client['id']; coach=u['role']=='coach'
        if action=='template_save':
            check(coach); w=workout(c,client,p.get('workout_id')); ex=pack(c,w)['exercises']
            check(w['status']!='rest' and ex,'Добавьте упражнения в тренировку',400)
            title=required(p.get('title'),120)
            fields=('position','name','sets','reps','weight','video','notes','library_id','rest_seconds')
            data=[{k:e[k] for k in fields} for e in ex]
            tid=uid();q(c,'INSERT INTO fc_templates(id,coach_id,title,notes,exercises,created) VALUES(?,?,?,?,?,?)',(tid,ident,title,w['notes'],json.dumps(data,ensure_ascii=False),now()))
            return {'id':tid}
        if action=='template_apply':
            check(coach); t=one(c,'SELECT * FROM fc_templates WHERE id=? AND coach_id=?',(clean(p.get('id'),40),ident));check(t,'Шаблон не найден',404)
            d=dayval(p.get('day'));check(not one(c,'SELECT id FROM fc_workouts WHERE client_id=? AND day=?',(cid,d)),'На эту дату уже есть запись',409)
            wid=uid();q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,'planned','')",(wid,cid,d,t['title'],t['notes']))
            for e in json.loads(t['exercises']):
                if e['library_id']: library_item(c,ident,e['library_id'],True)
                q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,results) VALUES(?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),wid,*[e[k] for k in ('position','name','sets','reps','weight','video','notes','library_id','rest_seconds')]))
            return {'id':wid}
        if action=='move_exercise':
            check(coach);w=workout(c,client,p.get('workout_id'));check(w['status']=='planned','Тренировка закрыта',409)
            es=pack(c,w)['exercises'];eid=clean(p.get('id'),40);idx=next((i for i,e in enumerate(es) if e['id']==eid),-1);check(idx>=0,'Упражнение не найдено',404)
            delta=number(p.get('delta'),-1,1,'Некорректное направление');other=idx+delta
            if delta and 0<=other<len(es):
                es[idx],es[other]=es[other],es[idx]
                for i,e in enumerate(es):q(c,'UPDATE fc_exercises SET position=? WHERE id=? AND workout_id=?',(i+1,e['id'],w['id']))
            return {'ok':True}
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
            w=workout(c,client,p.get('workout_id')); e=one(c,'SELECT id FROM fc_exercises WHERE id=? AND workout_id=?',(clean(p.get('id'),40),w['id']));check(e,'Упражнение не найдено',404)
            col='coach_reply' if coach else 'client_comment'
            q(c,f'UPDATE fc_exercises SET {col}=? WHERE id=?',(clean(p.get('body'),2000),e['id']));return {'ok':True}
        if action=='calendar':
            m=monthval(p.get('month')); return {'days':allrows(c,'SELECT id,day,title,status,rating FROM fc_workouts WHERE client_id=? AND day LIKE ? ORDER BY day',(cid,m+'%'))}
        if action=='day': return {'workout':pack(c,one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,dayval(p.get('day')))))}
        if action=='save_workout':
            check(coach); d=dayval(p.get('day')); title=required(p.get('title'),120); notes=clean(p.get('notes'),2000); status=p.get('status','planned'); check(status in ('planned','rest'),'Некорректный тип',400)
            old=one(c,'SELECT * FROM fc_workouts WHERE client_id=? AND day=?',(cid,d)); wid=old['id'] if old else uid()
            if old: check(old['status']!='done','Завершённую тренировку нельзя менять',409); q(c,'UPDATE fc_workouts SET title=?,notes=?,status=? WHERE id=?',(title,notes,status,wid))
            else:q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,?, '')",(wid,cid,d,title,notes,status))
            return {'id':wid}
        if action=='copy_workout':
            check(coach); w=workout(c,client,p.get('id')); d=dayval(p.get('day')); check(not one(c,'SELECT id FROM fc_workouts WHERE client_id=? AND day=?',(cid,d)),'На эту дату уже есть запись',409); wid=uid()
            q(c,"INSERT INTO fc_workouts(id,client_id,day,title,notes,status,feedback) VALUES(?,?,?,?,?,?, '')",(wid,cid,d,w['title'],w['notes'],'rest' if w['status']=='rest' else 'planned'))
            for e in pack(c,w)['exercises']: q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,results) VALUES(?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),wid,e['position'],e['name'],e['sets'],e['reps'],e['weight'],e['video'],e['notes'],e['library_id'],e['rest_seconds']))
            return {'id':wid}
        if action=='delete_workout':
            check(coach); w=workout(c,client,p.get('id')); check(w['status']!='done','Нельзя удалить завершённую тренировку',409); q(c,'DELETE FROM fc_workouts WHERE id=?',(w['id'],)); return {'ok':True}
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
                if e:
                    check(not json.loads(e['results']) or sets==e['sets'],'Нельзя изменить число подходов после записи результата',409)
                    q(c,'UPDATE fc_exercises SET name=?,sets=?,reps=?,weight=?,video=?,notes=?,rest_seconds=? WHERE id=?',(*vals,rest,eid))
                else:
                    pos=one(c,'SELECT COALESCE(MAX(position),0)+1 AS n FROM fc_exercises WHERE workout_id=?',(w['id'],))['n']; q(c,"INSERT INTO fc_exercises(id,workout_id,position,name,sets,reps,weight,video,notes,library_id,rest_seconds,results) VALUES(?,?,?,?,?,?,?,?,?,?,?, '[]')",(uid(),w['id'],pos,*vals,lid,rest))
            elif action=='delete_exercise': check(coach and e); check(not json.loads(e['results']),'Есть результаты упражнения',409); q(c,'DELETE FROM fc_exercises WHERE id=?',(eid,))
            else:
                check(not coach and e); rs=p.get('results'); check(isinstance(rs,list) and len(rs)==e['sets'] and all(isinstance(x,dict) for x in rs),'Некорректные подходы',400)
                rs=[{'weight':clean(x.get('weight'),30),'reps':clean(x.get('reps'),30),'done':x.get('done') is True} for x in rs]; q(c,'UPDATE fc_exercises SET results=? WHERE id=?',(json.dumps(rs,ensure_ascii=False),eid))
            return {'ok':True}
        if action=='finish':
            check(not coach); w=workout(c,client,p.get('id')); check(w['status']=='planned','Тренировка недоступна',409); ex=pack(c,w)['exercises']; check(ex and any(r.get('done') for e in ex for r in e['results']),'Отметьте хотя бы один выполненный подход',400)
            try: rating=int(p.get('rating',0))
            except (ValueError,TypeError):raise APIError('Выберите оценку')
            check(1<=rating<=5,'Выберите оценку 1–5',400); q(c,"UPDATE fc_workouts SET status='done',rating=?,feedback=? WHERE id=?",(rating,clean(p.get('feedback'),2000),w['id'])); return {'ok':True}
        if action=='messages':
            d=dayval(p['day']) if p.get('day') else ''; args=(cid,d) if d else (cid,); cond='client_id=?'+(' AND day=?' if d else '')
            rows=allrows(c,'SELECT * FROM fc_messages WHERE '+cond+' ORDER BY created DESC,id DESC LIMIT 100',args); q(c,'UPDATE fc_messages SET read_at=? WHERE '+cond+' AND sender_id<>? AND read_at IS NULL',(now(),*args,ident)); return {'messages':rows[::-1]}
        if action=='send':
            d=dayval(p['day']) if p.get('day') else ''; body=required(p.get('body'),3000); q(c,'INSERT INTO fc_messages(id,client_id,sender_id,day,body,created) VALUES(?,?,?,?,?,?)',(uid(),cid,ident,d,body,now())); return {'ok':True}
        raise APIError('Неизвестное действие',404)

def application(environ,start_response):
    path=environ.get('PATH_INFO','/'); method=environ.get('REQUEST_METHOD','GET'); status=200
    headers=[('X-Content-Type-Options','nosniff'),('Referrer-Policy','no-referrer'),('Cache-Control','no-store')]
    try:
        if method=='GET' and path=='/':
            data=(ROOT/'index.html').read_bytes(); headers.append(('Content-Type','text/html; charset=utf-8'))
        elif method=='GET' and path=='/health': data=b'{"ok":true}';headers.append(('Content-Type','application/json'))
        elif method=='POST' and re.fullmatch(r'/api/[a-z_]+',path):
            length=int(environ.get('CONTENT_LENGTH') or 0); check(0<length<=100000,'Некорректный запрос',400)
            try:p=json.loads(environ['wsgi.input'].read(length)); check(isinstance(p,dict),'Некорректный запрос',400)
            except (ValueError,UnicodeError):raise APIError('Некорректный JSON')
            data=json.dumps(api(path.rsplit('/',1)[-1],p,environ.get('HTTP_AUTHORIZATION','').removeprefix('Bearer ')),ensure_ascii=False).encode();headers.append(('Content-Type','application/json; charset=utf-8'))
        else:raise APIError('Не найдено',404)
    except APIError as e: status=e.status; data=json.dumps({'error':e.msg},ensure_ascii=False).encode(); headers.append(('Content-Type','application/json; charset=utf-8'))
    except Exception as e:
        import traceback; traceback.print_exc(); status=500;data=b'{"error":"Server error"}';headers.append(('Content-Type','application/json'))
    start_response(f'{status} '+{200:'OK',400:'Bad Request',401:'Unauthorized',403:'Forbidden',404:'Not Found',409:'Conflict',429:'Too Many Requests',500:'Internal Server Error'}.get(status,'Error'),headers+[('Content-Length',str(len(data)))]); return [data]
if __name__=='__main__':
    from wsgiref.simple_server import make_server
    make_server('127.0.0.1' if DEV else '0.0.0.0',int(os.getenv('PORT','8000')),application).serve_forever()
