# リファレンスの図（docs/images/ref_*.svg）を作る。使い方: python scripts/make_figures.py（色と形は overview.svg に合わせる）
import sys
FONT="'Yu Gothic UI','Hiragino Sans','Noto Sans JP','Noto Sans CJK JP',Meiryo,sans-serif"
MONO="Consolas,'Cascadia Mono','MS Gothic','Noto Sans Mono CJK JP',monospace"
INK='#2f4a55'; SUB='#5b6e76'; BLUE='#5f8fa3'; BLUEF='#eef4f6'; ORG='#d08a2c'; ORGF='#fdf1dc'; GRN='#4f8a5b'; GRNF='#e6f2e8'; GREY='#aab3b7'; LINE='#d9dcd6'
def esc(s): return s.replace('&','&amp;').replace('<','&lt;').replace('>','&gt;')
class Fig:
    def __init__(s,w,h,label): s.w=w;s.h=h;s.label=label;s.o=[]
    def text(s,x,y,t,size=15,fill=INK,weight=400,anchor='start',mono=False):
        f=f' font-family="{MONO}"' if mono else ''
        s.o.append(f'<text x="{x}" y="{y}" font-size="{size}" fill="{fill}" font-weight="{weight}" text-anchor="{anchor}"{f} xml:space="preserve">{esc(t)}</text>')
    def parts(s,x,y,ps,size=14.5):
        sp=''.join(f'<tspan fill="{c}" font-weight="{w}">{esc(tx)}</tspan>' for tx,c,w in ps)
        s.o.append(f'<text x="{x}" y="{y}" font-size="{size}" font-family="{MONO}" xml:space="preserve">{sp}</text>')
    def rect(s,x,y,w,h,fill=BLUEF,stroke=BLUE,rx=8,sw=1.5,dash=None):
        d=f' stroke-dasharray="{dash}"' if dash else ''
        s.o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}"{d}/>')
    def arrow(s,pts,color=BLUE,dash=None,sw=2):
        d=f' stroke-dasharray="{dash}"' if dash else ''
        m={BLUE:'a',ORG:'o',GREY:'g',GRN:'n'}[color]
        p='M'+' L'.join(f'{x} {y}' for x,y in pts)
        s.o.append(f'<path d="{p}" fill="none" stroke="{color}" stroke-width="{sw}"{d} marker-end="url(#{m})" stroke-linejoin="round"/>')
    def table(s,x,y,title,cols,rows,widths,hi=(),dim=(),rh=26,color=BLUE,fillc=BLUEF,blank=(),colors=None):
        colors=colors or {}
        W=sum(widths); s.text(x,y-8,title,15,INK,700)
        s.rect(x,y,W,rh*(len(rows)+1),'#ffffff',color,6)
        s.o.append(f'<path d="M{x} {y+rh}H{x+W}" stroke="{color}" stroke-width="1.5"/>')
        s.o.append(f'<path d="M{x+1} {y+rh}V{y+7}a6 6 0 0 1 6-6H{x+W-7}a6 6 0 0 1 6 6V{y+rh}z" fill="{fillc}"/>')
        cx=x
        for c,w in zip(cols,widths): s.text(cx+10,y+18,c,13,SUB,700); cx+=w
        for i,r in enumerate(rows):
            ry=y+rh*(i+1)
            if i in hi or i in colors:
                fc_,sc_=colors.get(i,(ORGF,ORG))
                s.o.append(f'<rect x="{x+2}" y="{ry+2}" width="{W-4}" height="{rh-4}" rx="4" fill="{fc_}" stroke="{sc_}" stroke-width="1.5"/>')
            elif i: s.o.append(f'<path d="M{x+6} {ry}H{x+W-6}" stroke="{LINE}"/>')
            cx=x
            for j,(c,w) in enumerate(zip(r,widths)):
                s.text(cx+10,ry+18,c,14,GREY if i in dim or (i,j) in blank else INK); cx+=w
        return [(y+rh*(i+1)+rh/2) for i in range(len(rows))]
    def save(s,name):
        mk=''.join(f'<marker id="{i}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0 0L10 5L0 10z" fill="{c}"/></marker>' for i,c in (('a',BLUE),('o',ORG),('g',GREY),('n',GRN)))
        t=f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {s.w} {s.h}" width="{s.w}" height="{s.h}" role="img" aria-label="{esc(s.label)}" font-family="{FONT}">\n<defs>{mk}</defs>\n<rect x="1" y="1" width="{s.w-2}" height="{s.h-2}" rx="14" fill="#fbfaf7" stroke="{LINE}"/>\n'+'\n'.join(s.o)+'\n</svg>\n'
        open('docs/images/'+name,'w',encoding='utf-8',newline='\n').write(t)
def code(f,x,y,lines,hi=None,lh=24,size=15):
    for i,l in enumerate(lines):
        f.text(x,y+lh*i,l,size,ORG if hi is not None and i in hi else INK,700 if hi is not None and i in hi else 400,mono=True)

# 1. 1 行ずつ読む
f=Fig(900,300,'入力のデータを 1 行ずつ読み、ステップの中の文を上から順に動かして、出力に 1 行ずつ書く')
for x,t in ((110,'入力'),(450,'処理（ステップ）'),(770,'出力')): f.text(x,40,t,18,INK,700,'middle')
ys=f.table(30,88,'例.売上',['明細ID','数量'],[['1','2'],['2','1'],['3','5'],['…','…']],[80,80],hi=(1,))
f.text(110,236,'今読んでいる 1 行',13,ORG,700,'middle'); f.arrow([(110,222),(110,198)],ORG,sw=1.5) if False else None
f.rect(290,66,320,150,'#ffffff',BLUE,10)
code(f,312,98,['STREAM 例.売上;','   点数 = 数量 * 10;','   OUTPUT work.結果;','RUN;'])
f.arrow([(590,112),(590,156)],ORG); f.text(584,188,'上から',12,ORG,700,'end'); f.text(584,203,'順に動く',12,ORG,700,'end')
f.arrow([(192,ys[1]),(288,ys[1])],ORG)
ys2=f.table(690,88,'work.結果',['明細ID','数量','点数'],[['1','2','20'],['2','1','10'],['','',''],['','','']],[70,56,56],hi=(1,))
f.arrow([(612,ys2[1]),(688,ys2[1])],ORG)
f.o.append(f'<path d="M560 216 C560 262 340 262 340 222" fill="none" stroke="{BLUE}" stroke-width="2" stroke-dasharray="5 4" marker-end="url(#a)"/>')
f.text(450,276,'1 行読むたびに、繰り返す',14,BLUE,700,'middle')
f.save('ref_stream.svg')

# 2. IF
f=Fig(760,290,'IF は上から順に調べて、最初に合った所の文だけを動かす。どれにも合わなければ ELSE の文を動かす')
rows=[("IF 数量 >= 5","区分 = '大口';"),("ELSE IF 数量 >= 2","区分 = '中口';"),("ELSE","区分 = '小口';")]
for i,(c,s_) in enumerate(rows):
    y=44+i*74
    f.rect(40,y,250,44,BLUEF,BLUE,22); f.text(165,y+28,c,15,INK,700,'middle',mono=True)
    f.rect(400,y,220,44,GRNF,GRN,8); f.text(510,y+28,s_,15,INK,400,'middle',mono=True)
    f.arrow([(292,y+22),(398,y+22)],GRN); f.text(345,y+14,'合う' if i<2 else 'どれにも合わない',12,GRN,700,'middle')
    if i<2: f.arrow([(165,y+46),(165,y+72)],GREY); f.text(175,y+64,'合わない',12,SUB)
    f.o.append(f'<path d="M620 {y+22}H690" fill="none" stroke="{GRN}" stroke-width="2"/>')
f.arrow([(690,66),(690,250)],GRN); f.text(690,272,'次の文へ',14,INK,700,'middle')
f.text(40,26,'数量が 5 の行は、1 つ目で合うので、2 つ目は調べない',13,SUB)
f.save('ref_if.svg')

# 3. where= と IF
f=Fig(900,360,'where= は読む前に行を選ぶので、合わない行はステップに入ってこない。IF は読んだ後に選ぶので、合わない行も入ってきて、書き出されないだけ')
def lane(y,title,sub,passed,steptxt,stepsub,gate):
    f.text(30,y+4,title,16,INK,700,mono=True); f.text(30,y+26,sub,13,SUB)
    q=[2,1,5,3,1]
    f.text(30,y+62,'数量',13,SUB,700)
    for i,v in enumerate(q):
        ok=v>=3; x=74+i*44
        f.rect(x,y+42,36,30,ORGF if ok else '#ffffff',ORG if ok else GREY,6); f.text(x+18,y+62,str(v),15,INK if ok else SUB,700 if ok else 400,'middle')
    if gate:
        f.o.append(f'<path d="M318 {y+30}V{y+84}" stroke="{ORG}" stroke-width="3" stroke-linecap="round"/>'); f.text(318,y+104,'ここで選ぶ',12,ORG,700,'middle')
        f.arrow([(298,y+57),(312,y+57)],GREY,sw=1.5); f.arrow([(324,y+57),(418,y+57)],ORG); f.text(372,y+48,'2 行だけ',12,ORG,700,'middle')
    else:
        f.arrow([(298,y+57),(418,y+57)],BLUE); f.text(358,y+48,'5 行とも',12,BLUE,700,'middle')
    f.rect(420,y+30,220,56,'#ffffff',BLUE,10); f.text(530,y+(54 if stepsub else 63),steptxt,15,INK,700,'middle'); f.text(530,y+74,stepsub,12,ORG if not gate else SUB,700 if not gate else 400,'middle')
    f.arrow([(642,y+57),(738,y+57)],ORG); f.text(690,y+48,'2 行',12,ORG,700,'middle')
    for i,v in enumerate((5,3)):
        f.rect(742+i*44,y+42,36,30,ORGF,ORG,6); f.text(760+i*44,y+62,str(v),15,INK,700,'middle')
    f.text(782,y+100,'結果は同じ',12,SUB,400,'middle')
lane(34,'STREAM 例.売上 where=(数量 >= 3);','読む前に選ぶ。合わない行は、ステップに入ってこない',2,'ステップは 2 回動く','',True)
f.o.append(f'<path d="M30 182H870" stroke="{LINE}" stroke-width="1.5"/>')
lane(210,'IF 数量 >= 3 THEN OUTPUT work.結果;','読んだ後に選ぶ。合わない行も入ってきて、書き出されないだけ',5,'ステップは 5 回動く','この中の IF で選ぶ',False)
f.save('ref_where_if.svg')

# 4. ステップを並べる
f=Fig(900,170,'ステップ 1 が売上を読んで work.点数表を書き、ステップ 2 がそれを読んで work.結果を書く')
def ds(x,name,sub,c=BLUE,fc=BLUEF): f.rect(x,58,140,60,fc,c,30); f.text(x+70,84,name,15,INK,700,'middle'); f.text(x+70,104,sub,12,SUB,400,'middle')
def st(x,name,sub): f.rect(x,52,176,72,'#ffffff',BLUE,10); f.text(x+88,82,name,15,INK,700,'middle'); f.text(x+88,104,sub,12.5,SUB,400,'middle',mono=True)
ds(24,'例.売上','元のデータ'); st(200,'ステップ 1','点数 = 数量 * 10;'); ds(412,'work.点数表','途中の結果',ORG,ORGF); st(588,'ステップ 2','where=(点数 >= 30)'); ds(800-24+0,'','') if False else None
f.rect(796,58,84,60,GRNF,GRN,30); f.text(838,84,'work.結果',13.5,INK,700,'middle'); f.text(838,104,'結果',12,SUB,400,'middle')
for a,b in ((166,198),(378,410),(554,586),(766,794)): f.arrow([(a,88),(b,88)])
f.text(450,32,'上から 1 つずつ動く。前のステップが終わってから、次が始まる',14,SUB,400,'middle')
f.text(482,146,'前のステップが書いたデータを、次のステップで読む',13,ORG,700,'middle')
f.save('ref_steps.svg')

# 5. LOOKUP
f=Fig(900,350,'売上の今の行の顧客ID で名簿を探し、見つかった行の顧客名を今の行に付ける。名簿に無い C003 は、顧客名が空のまま残る')
a=f.table(30,70,'例.売上（1 行ずつ読む）',['明細ID','顧客ID'],[['1','C001'],['2','C002'],['3','C001'],['4','C003'],['5','C002']],[76,84],hi=(0,3))
b=f.table(350,140,'例.名簿（参照データ）',['顧客ID','顧客名'],[['C001','山田'],['C002','佐藤']],[84,84],hi=(0,),color=GRN,fillc=GRNF)
c=f.table(670,70,'work.結果',['明細ID','顧客ID','顧客名'],[['1','C001','山田'],['2','C002','佐藤'],['3','C001','山田'],['4','C003','（空）'],['5','C002','佐藤']],[64,76,70],hi=(0,3),blank=((3,2),))
f.arrow([(192,a[0]),(348,b[0])],ORG); f.text(200,a[0]-10,'① key=顧客ID で探す',12.5,ORG,700)
f.arrow([(520,b[0]),(668,c[0])],ORG); f.text(662,a[0]-10,'② keep=顧客名 を付ける',12.5,ORG,700,'end')
yy=a[3]+62
f.arrow([(192,a[3]),(300,yy),(430,yy)],GREY,'5 4'); f.rect(432,yy-18,150,36,'#ffffff',GREY,8,dash='5 4'); f.text(507,yy+5,'C003 は名簿に無い',12.5,SUB,400,'middle')
f.arrow([(584,yy),(630,yy),(668,c[3])],GREY,'5 4')
f.text(450,322,'行は減らない・増えない。見つからなければ、付ける列が空になるだけ',14,INK,700,'middle')
f.save('ref_lookup.svg')

# 6. 分かれたファイルをまとめて読む
f=Fig(900,250,'m2610・m2611・m2612 の 3 つのファイルを、STREAM 月.m26: が名前の順に続けて読み、1 つの長いデータとして処理する')
f.text(30,40,"データ/月別 のファイル",15,INK,700)
for i,(n,r) in enumerate((('m2610','明細ID 1, 2'),('m2611','明細ID 3, 4'),('m2612','明細ID 5'))):
    y=58+i*58; f.rect(30,y,220,46,BLUEF,BLUE,8); f.text(46,y+20,n+'.parquet',14,INK,700,mono=True); f.text(46,y+38,r,12.5,SUB)
    f.arrow([(252,y+23),(330,139)] if i!=1 else [(252,y+23),(330,y+23)])
f.rect(334,104,236,70,'#ffffff',ORG,10); f.text(452,134,'STREAM 月.m26:',16,INK,700,'middle',mono=True); f.text(452,157,'m26 で始まるものを、名前の順に',12.5,ORG,700,'middle')
f.arrow([(572,139),(640,139)],ORG)
f.text(650,96,'1 つの長いデータ',15,INK,700)
for i in range(5):
    x=650+i*46; c=(BLUE,BLUE,ORG,ORG,GRN)[i]; fc=(BLUEF,BLUEF,ORGF,ORGF,GRNF)[i]
    f.rect(x,112,40,54,fc,c,6); f.text(x+20,146,str(i+1),17,INK,700,'middle')
f.text(765,188,'明細ID',12.5,SUB,400,'middle')
f.text(452,226,'SQL の UNION ALL に当たる。ファイルが増えても、スクリプトは同じ',14,INK,700,'middle')
f.save('ref_prefix.svg')

# 7. FOREACH（紐づく行を全部回す）
f=Fig(900,330,'名簿の C001 の行に、住所の履歴が 3 行紐づく。FOREACH は 3 行を順に取り出し、中の OUTPUT が 3 回動くので、結果は 3 行になる')
a=f.table(30,96,'例.名簿（1 行ずつ読む）',['顧客ID'],[['C001'],['C002']],[110],hi=(0,))
b=f.table(250,70,'例.顧客（住所の履歴）',['顧客ID','更新日','住所'],[['C001','2025-04-01','千代田区'],['C001','2026-06-01','港区'],['C001','2026-09-01','新宿区'],['C002','2026-01-10','大阪市'],['C002','','堺市']],[72,104,84],hi=(0,1,2),color=GRN,fillc=GRNF)
c=f.table(620,70,'work.結果',['顧客ID','更新日','住所'],[['C001','2025-04-01','千代田区'],['C001','2026-06-01','港区'],['C001','2026-09-01','新宿区'],['C002','2026-01-10','大阪市'],['C002','','堺市']],[66,100,84],hi=(0,1,2))
for i in range(3): f.arrow([(142,a[0]),(248,b[i])],ORG,sw=1.6); f.arrow([(512,b[i]),(618,c[i])],ORG,sw=1.6)
f.text(140,a[0]+62,'key=顧客ID の',12.5,ORG,700,'middle'); f.text(140,a[0]+80,'合う行を全部',12.5,ORG,700,'middle')
f.text(565,56,'1 行ごとに OUTPUT',12.5,ORG,700,'middle')
f.text(450,272,'名簿の 1 行に 3 行が紐づくと、FOREACH の中の文は 3 回動く',14,INK,700,'middle')
f.text(450,296,'LOOKUP は、このうち 1 件だけを使う（行は増えない）',13,SUB,400,'middle')
f.save('ref_foreach.svg')

# 8. その時点の行を選ぶ
f=Fig(900,270,'C001 の住所の履歴を時間の順に並べた線。基準日 2026-07-07 より前で、いちばん新しい 2026-06-01 の港区を選ぶ。今の最新の新宿区は、基準日より後なので選ばない')
f.text(30,40,'C001 の住所の履歴',15,INK,700)
f.arrow([(50,150),(860,150)],GREY); f.text(862,174,'日付',12.5,SUB,400,'end')
pts=((140,'2025-04-01','千代田区',False),(430,'2026-06-01','港区',True),(700,'2026-09-01','新宿区',False))
for x,d,n,ok in pts:
    f.o.append(f'<circle cx="{x}" cy="150" r="8" fill="{ORG if ok else "#ffffff"}" stroke="{ORG if ok else BLUE}" stroke-width="2.5"/>')
    f.rect(x-62,76,124,50,ORGF if ok else BLUEF,ORG if ok else BLUE,8); f.text(x,97,n,15,INK,700,'middle'); f.text(x,116,d,12.5,SUB,400,'middle',mono=True)
bx=530
f.o.append(f'<path d="M{bx} 60V212" stroke="{GRN}" stroke-width="2.5" stroke-dasharray="6 4"/>'); f.text(bx,232,'基準日 2026-07-07',13.5,GRN,700,'middle'); f.text(bx,250,'（売上日の 90 日前）',12,SUB,400,'middle')
f.o.append(f'<path d="M56 190H{bx-8}" stroke="{ORG}" stroke-width="2"/><path d="M56 184V196M{bx-8} 184V196" stroke="{ORG}" stroke-width="2"/>')
f.text(290,210,'基準日より前の行のうち、いちばん新しい行を選ぶ',13,ORG,700,'middle')
f.text(700,196,'今の最新だが、',12.5,SUB,400,'middle'); f.text(700,213,'基準日より後なので選ばない',12.5,SUB,400,'middle')
f.save('ref_asof.svg')

# 9. 状態をたどる
f=Fig(900,340,'注文の状態の移り変わり。なし から 受付 で受付済みに、受付済みから 出荷 で出荷済みに、取消依頼 で取消済みになる。A1 は受付・出荷の後の取消依頼と住所変更では変わらず出荷済み、A2 は受付の後の取消依頼で取消済みになる')
def st(x,y,n,c=BLUE,fc=BLUEF,w=112): f.rect(x,y,w,42,fc,c,21); f.text(x+w/2,y+27,n,14.5,INK,700,'middle')
f.text(30,38,'決まり（今の状態と出来事で、次の状態が決まる）',15,INK,700)
st(40,70,'なし','#aab3b7','#ffffff'); st(260,70,'受付済み'); st(500,48,'出荷済み',GRN,GRNF); st(500,112,'取消済み',ORG,ORGF)
f.arrow([(154,91),(258,91)]); f.text(206,82,'受付',13,BLUE,700,'middle')
f.arrow([(374,84),(498,69)],GRN); f.text(432,62,'出荷',13,GRN,700,'middle')
f.arrow([(374,98),(498,133)],ORG); f.text(426,134,'取消依頼',13,ORG,700,'middle')
f.text(640,74,'出荷済み・取消済みからは、',12.5,SUB); f.text(640,92,'どの出来事でも変わらない',12.5,SUB)
f.o.append(f'<path d="M30 176H870" stroke="{LINE}" stroke-width="1.5"/>')
f.text(30,204,'枝番の順にたどる（sortkey=枝番）',15,INK,700)
def trace(y,oid,steps,final,c,fc):
    f.text(30,y+26,oid,15,INK,700,mono=True); x=70
    for i,(ev,to) in enumerate(steps):
        ok=to is not None
        f.rect(x,y,122,40,'#ffffff' if ok else '#f4f5f3',BLUE if ok else GREY,8,dash=None if ok else '5 4')
        f.text(x+61,y+17,f'{i+1}. {ev}',13,INK if ok else SUB,700 if ok else 400,'middle'); f.text(x+61,y+33,('→ '+to) if ok else '変わらない',11.5,BLUE if ok else SUB,400,'middle')
        x+=122
        if i<len(steps)-1: f.arrow([(x+2,y+20),(x+22,y+20)],GREY,sw=1.5); x+=24
    f.arrow([(x+4,y+20),(718,y+20)],c); st(722,y-1,final,c,fc,124)
trace(222,'A1',(('受付','受付済み'),('出荷','出荷済み'),('取消依頼',None),('住所変更',None)),'出荷済み',GRN,GRNF)
trace(282,'A2',(('受付','受付済み'),('取消依頼','取消済み')),'取消済み',ORG,ORGF)
f.save('ref_state.svg')

# 10. GROUPBY
f=Fig(900,300,'売上の 5 行を読みながら、顧客ID ごとに数量を足しておく。C001 は 2 と 5 で 7、C002 は 1 と 1 で 2、C003 は 3。全部読み終わってから、顧客ごとに 1 行ずつ書き出す')
K={'C001':(ORGF,ORG),'C002':(BLUEF,BLUE),'C003':(GRNF,GRN)}
rows=[['C001','2'],['C002','1'],['C001','5'],['C003','3'],['C002','1']]
a=f.table(30,74,'例.売上（1 行ずつ読む）',['顧客ID','数量'],rows,[90,60],colors={i:K[r_[0]] for i,r_ in enumerate(rows)})
f.text(455,50,'まとまりごとに、足しておく',15,INK,700,'middle')
by={}
for i,(k,expr) in enumerate((('C001','2 + 5 = 7'),('C002','1 + 1 = 2'),('C003','3'))):
    y=78+i*62; fc,sc=K[k]; by[k]=y+23
    f.rect(340,y,230,46,fc,sc,10); f.text(358,y+29,k,15,INK,700,mono=True); f.text(552,y+29,expr,15,INK,400,'end',mono=True)
for i,r_ in enumerate(rows): f.arrow([(182,a[i]),(338,by[r_[0]])],K[r_[0]][1],sw=1.6)
c=f.table(690,100,'work.顧客別',['顧客ID','数量'],[['C001','7'],['C002','2'],['C003','3']],[90,60],colors={0:K['C001'],1:K['C002'],2:K['C003']})
for i,k in enumerate(('C001','C002','C003')): f.arrow([(572,by[k]),(688,c[i])],K[k][1],sw=1.6)
f.text(765,232,'全部読み終わってから、',12.5,SUB,400,'middle'); f.text(765,249,'key= の順に書き出す',12.5,SUB,400,'middle')
f.text(260,280,'key=顧客ID が同じ行を、同じ所に足す（sum=数量）',14,INK,700,'middle')
f.save('ref_groupby.svg')

# 11. OUTPUT と APPEND
f=Fig(900,300,'OUTPUT は、データを丸ごと作り直すので、前の行は無くなる。APPEND は、前の行をそのままにして、後ろに行を足す')
def chip(x,y,t_,c=BLUE,fc=BLUEF,dash=None,tc=INK): f.rect(x,y,84,36,fc,c,8,dash=dash); f.text(x+42,y+24,t_,14,tc,700 if dash is None else 400,'middle')
def lane2(y,title,sub,after):
    f.text(30,y,title,16,INK,700,mono=True); f.text(30,y+22,sub,13,SUB)
    f.text(30,y+62,'前',13,SUB,700); chip(60,y+38,'1  済'); chip(150,y+38,'2  済')
    f.arrow([(250,y+56),(400,y+56)],ORG)
    f.text(420,y+62,'後',13,SUB,700); x=450
    for t_,kind in after:
        if kind=='gone': chip(x,y+38,t_,GREY,'#ffffff','5 4',GREY)
        elif kind=='new': chip(x,y+38,t_,ORG,ORGF)
        else: chip(x,y+38,t_)
        x+=90
lane2(44,'OUTPUT 結果.注文;','丸ごと作り直す。前の行は無くなる',(('1  済','gone'),('2  済','gone'),('3  新','new')))
f.text(735,106,'← 残るのは 3 だけ',12.5,ORG,700)
f.o.append(f'<path d="M30 152H870" stroke="{LINE}" stroke-width="1.5"/>')
lane2(186,'APPEND 結果.注文; … INSERT;','前の行はそのまま。後ろに足す',(('1  済','keep'),('2  済','keep'),('3  新','new')))
f.text(735,248,'← 3 行になる',12.5,ORG,700)
f.save('ref_append.svg')

# 12. 版
f=Fig(900,340,'注文.parquet の中には、元の行（版 1）の後ろに、直した分（版 2）と消した分（版 3）が足されている。version=1 で読むと元の 3 行、何も書かずに読むと、直した分と消した分を重ねた最新の 2 行になる')
f.text(30,40,'結果/注文.parquet の中',15,INK,700); f.text(30,320,'直した分だけを、後ろに足していく',13,SUB)
bx=[(64,96,'版 1','元の行','1 未入金 ／ 2 未入金 ／ 3 未入金',BLUE,BLUEF),(172,56,'版 2','UPDATE','番号 2 の 状態 → 入金済み',ORG,ORGF),(240,56,'版 3','DELETE','番号 3 を消した',GREY,'#f4f5f3')]
for y,h,v,k,d,c,fc in bx:
    f.rect(30,y,380,h,fc,c,10); f.text(46,y+24,v,15,INK,700); f.text(100,y+24,k,13,c if c!=GREY else SUB,700); f.text(46,y+46,d,13.5,INK)
f.text(46,64+72,'（番号・状態の列。3 行）',12,SUB)
f.arrow([(220,162),(220,170)],GREY,sw=1.5); f.arrow([(220,230),(220,238)],GREY,sw=1.5)
a=f.table(650,64,'STREAM 結果.注文 version=1;',['番号','状態'],[['1','未入金'],['2','未入金'],['3','未入金']],[60,110])
f.arrow([(412,112),(648,112)],BLUE); f.text(530,104,'版 1 だけを読む',12.5,BLUE,700,'middle')
b=f.table(650,222,'STREAM 結果.注文;（最新）',['番号','状態'],[['1','未入金'],['2','入金済み']],[60,110],hi=(1,))
f.o.append(f'<path d="M418 70V292" stroke="{ORG}" stroke-width="2"/><path d="M412 70H418M412 292H418" stroke="{ORG}" stroke-width="2"/>')
f.arrow([(420,262),(648,262)],ORG); f.text(534,254,'全部を重ねて読む',12.5,ORG,700,'middle')
f.save('ref_version.svg')

# 13. RECALL（キーごとに覚える）
f=Fig(900,310,'明細 3 の C001 の行で、RECALL は C001 について覚えている 2 を思い出す。数量の 5 を足して 7 になり、RUN の直前に、C001 の値として 7 を覚え直す。C002 と C003 の値は、別々に覚えている')
a=f.table(30,74,'例.売上（読んだ順）',['明細ID','顧客ID','数量','累計'],[['1','C001','2','2'],['2','C002','1','1'],['3','C001','5','7'],['4','C003','3',''],['5','C002','1','']],[70,76,56,56],hi=(2,))
m=f.table(650,100,'覚えている値（顧客ID ごと）',['顧客ID','累計'],[['C001','2 → 7'],['C002','1'],['C003','（まだ無い）']],[84,130],hi=(0,),color=GRN,fillc=GRNF,blank=((2,1),))
f.arrow([(648,m[0]-7),(292,a[2]-7)],GRN); f.text(470,m[0]-22,'① RECALL で、C001 の 2 を思い出す',12.5,GRN,700,'middle')
f.arrow([(292,a[2]+8),(648,m[0]+8)],ORG); f.text(470,a[2]+34,'② 2 + 5 = 7 を、RUN; の直前に覚える',12.5,ORG,700,'middle')
f.text(160,252,'今読んでいる行（明細 3）',12.5,ORG,700,'middle')
f.text(450,282,'顧客ごとに別々に覚えるので、同じ顧客の行が離れていても、続きから足せる',14,INK,700,'middle')
f.save('ref_recall.svg')

# 14. バインド変数は、ステップが始まるときに値へ置き換わる
f=Fig(900,330,'BIND で空の対象を宣言し、ステップ 1 が bind.対象 に C003 と C002 を足す。ステップ 2 が始まるときに 1 回だけ bind.対象 を読み、書いてある @対象 を C003 と C002 に置き換えてから実行する')
f.rect(30,56,190,64,'#ffffff',BLUE,10); f.text(125,82,'BIND str 対象;',14.5,INK,700,'middle',mono=True); f.text(125,104,'空で始まる',12.5,SUB,400,'middle')
f.arrow([(222,88),(268,88)])
f.rect(270,56,250,64,'#ffffff',BLUE,10); f.text(395,82,'ステップ 1',15,INK,700,'middle'); f.text(395,104,'APPEND bind.対象; … INSERT;',12.5,SUB,400,'middle',mono=True)
f.arrow([(522,88),(608,88)],ORG); f.text(565,78,'足す',12.5,ORG,700,'middle')
f.rect(610,48,260,80,ORGF,ORG,40); f.text(740,78,'bind.対象',15,INK,700,'middle',mono=True); f.text(740,104,"'C003'　'C002'",15,INK,400,'middle',mono=True)
f.arrow([(740,130),(740,176)],ORG); f.text(728,150,'ステップ 2 が始まるときに、',12.5,ORG,700,'end'); f.text(728,167,'1 回だけ読む',12.5,ORG,700,'end')
f.rect(30,178,840,112,'#ffffff',BLUE,10); f.text(50,204,'ステップ 2',15,INK,700)
f.text(50,236,'書いたもの',13,SUB,700); f.parts(170,236,[('STREAM 例.売上 where=(顧客ID in (',INK,400),('@対象',ORG,700),('));',INK,400)])
f.text(50,268,'実行されるもの',13,SUB,700); f.parts(170,268,[('STREAM 例.売上 where=(顧客ID in (',INK,400),("'C003', 'C002'",ORG,700),('));',INK,400)])
f.text(450,314,'置き換えるのは、ステップごとに 1 回。最初の行から最後の行まで、同じ値で動く',14,INK,700,'middle')
f.save('ref_bind.svg')

# 15. STREAM と LOOKUP のメモリの使い方
f=Fig(900,330,'STREAM は、大きな表を数千行ずつ読んでは処理して手放すので、行が増えてもメモリはほとんど増えない。LOOKUP と FOREACH は、初めに表の全部を読んでメモリに置くので、表の大きさだけメモリを使う')
def panel(x,title,sub,rows,hi,note1,note2,copy):
    f.text(x,40,title,17,INK,700); f.text(x,62,sub,13,SUB)
    f.text(x+50,92,'ファイル',12.5,SUB,700,'middle')
    h=22
    for i in range(rows):
        on=i in hi
        f.rect(x,100+i*h,100,h-3,ORGF if on else BLUEF,ORG if on else BLUE,4,1.2)
    my=100+rows*h/2-11 if not copy else 100+rows*h/2-11
    f.arrow([(x+104,100+(min(hi)+len(hi)/2)*h-2),(x+178,170)],ORG)
    f.rect(x+180,100,190,150,'#ffffff',GRN,10); f.text(x+275,92,'メモリ',12.5,GRN,700,'middle')
    if copy:
        for i in range(rows): f.rect(x+225,120+i*h,100,h-3,ORGF,ORG,4,1.2)
        f.text(x+275,120+rows*h+18,'キーですぐ引ける表',12.5,INK,700,'middle')
    else:
        f.rect(x+225,158,100,h-3,ORGF,ORG,4,1.2); f.text(x+275,200,'今の数千行だけ',12.5,INK,700,'middle')
    f.text(x,278,note1,13.5,INK,700); f.text(x,298,note2,12.5,SUB)
panel(40,'STREAM','大きな表を書く',7,(2,),'少しずつ読んで、処理したら手放す','行が増えても、メモリはほとんど増えない',False)
f.o.append(f'<path d="M450 30V300" stroke="{LINE}" stroke-width="1.5"/>')
panel(480,'LOOKUP・FOREACH','小さな表を書く',3,(0,1,2),'初めに全部を読んで、メモリに置く','表の大きさだけ、メモリを使う',True)
f.save('ref_memory.svg')

# 16. HIVE 形式のフォルダ
f=Fig(900,300,'蓄積フォルダの下に 年=2026 フォルダがあり、その下に 月=10・月=11・月=12 のフォルダがあって、それぞれに Parquet のファイルが入っている。where=(月 = 11) と書くと、月=11 のフォルダだけを開き、ほかは開かない')
def folder(x,y,name,on=True,hi=False):
    c=ORG if hi else (BLUE if on else GREY); fc=ORGF if hi else (BLUEF if on else '#f4f5f3')
    f.o.append(f'<path d="M{x} {y+6}h14l5 6h{150-19}v26H{x}z" fill="{fc}" stroke="{c}" stroke-width="1.5" stroke-linejoin="round"/>')
    f.text(x+12,y+31,name,14,INK if on or hi else SUB,700,mono=True)
def filebox(x,y,name,hi=False):
    c=ORG if hi else GREY; f.rect(x,y+8,210,28,'#ffffff',c,5,1.2); f.text(x+10,y+27,name,12.5,INK if hi else SUB,400,mono=True)
f.text(30,36,'データ/置き場',14,SUB,700)
folder(30,44,'蓄積/')
f.o.append(f'<path d="M50 84V118H70" fill="none" stroke="{GREY}" stroke-width="1.5"/>'); folder(72,96,'年=2026/')
for i,(m,hi) in enumerate((('月=10/',False),('月=11/',True),('月=12/',False))):
    y=148+i*48
    f.o.append(f'<path d="M92 {136 if i==0 else y-30}V{y+24}H112" fill="none" stroke="{GREY}" stroke-width="1.5"/>')
    folder(114,y,m,False,hi); f.o.append(f'<path d="M264 {y+24}H284" stroke="{ORG if hi else GREY}" stroke-width="1.5"/>'); filebox(286,y,'part-0000'+str(i)+'-….parquet',hi)
f.rect(560,60,310,58,'#ffffff',ORG,10); f.text(715,84,'STREAM 置き場.蓄積',14,INK,700,'middle',mono=True); f.text(715,105,"where=(月 = '11');",14,ORG,700,'middle',mono=True)
f.arrow([(715,120),(715,196),(500,220)],ORG); f.text(728,170,'合うフォルダだけを開く',13,ORG,700)
f.text(520,178,'開かない',12.5,SUB); f.text(520,274,'開かない',12.5,SUB)
f.text(700,262,'何年分たまっても、',13,INK,700,'middle'); f.text(700,281,'読む量は 1 か月分',13,INK,700,'middle')
f.save('ref_hive.svg')

# 17. つなぐ相手
f=Fig(900,360,'スクリプトの STREAM・LOOKUP・OUTPUT・APPEND の書き方は 1 つ。ライブラリの文を変えるだけで、相手が、この PC の Parquet・S3 の Parquet・HIVE 形式のフォルダ・CSV・Excel・データベースに変わる。Excel は読むだけで、ほかは読むことも書くこともできる')
f.rect(330,120,240,150,ORGF,ORG,12); f.text(450,150,'スクリプト',15,INK,700,'middle')
for i,s_ in enumerate(('STREAM 名前.データ;','LOOKUP 名前.データ …;','OUTPUT 名前.データ;','APPEND 名前.データ;')): f.text(352,178+i*22,s_,13,INK,400,mono=True)
f.text(450,300,'書き方は、相手が変わっても同じ',14,INK,700,'middle'); f.text(450,322,'変えるのは、ライブラリの文だけ',13,SUB,400,'middle')
def peer(x,y,stmt,name,sub,both=True,left=True):
    f.rect(x,y,230,62,'#ffffff',BLUE,10); f.text(x+14,y+25,stmt,14.5,BLUE,700,mono=True); f.text(x+84,y+25,name,14,INK,700); f.text(x+14,y+47,sub,12.5,SUB)
    cy=y+31; ty=120+ (y-40)/250*150*0.9+10
    if left:
        f.arrow([(x+232,cy),(328,ty)],BLUE,sw=1.6)
        if both: f.arrow([(328,ty+12),(x+232,cy+12)],ORG,sw=1.6)
    else:
        f.arrow([(x-2,cy),(572,ty)],BLUE,sw=1.6)
        if both: f.arrow([(572,ty+12),(x-2,cy+12)],ORG,sw=1.6)
peer(30,40,'LIB','Parquet','この PC のフォルダ')
peer(30,150,'LIB','Parquet（S3）',"場所に 's3://…' と書く")
peer(30,260,'HIVE','分けたフォルダ','年=2026/月=12/ の形')
peer(640,40,'CSV','CSV のフォルダ','文字コードも選べる',left=False)
peer(640,150,'EXCEL','Excel のファイル','読むだけ',both=False,left=False)
peer(640,260,'ODBC','データベース','SQL は書かない',left=False)
f.o.append(f'<path d="M352 346h26" stroke="{BLUE}" stroke-width="2.2"/><path d="M462 346h26" stroke="{ORG}" stroke-width="2.2"/>')
f.text(384,350,'読む',12.5,SUB); f.text(494,350,'書く・足す',12.5,SUB)
f.save('ref_libraries.svg')
print('ok')
