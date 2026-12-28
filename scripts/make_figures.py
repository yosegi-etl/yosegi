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
    def rect(s,x,y,w,h,fill=BLUEF,stroke=BLUE,rx=8,sw=1.5,dash=None):
        d=f' stroke-dasharray="{dash}"' if dash else ''
        s.o.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" fill="{fill}" stroke="{stroke}" stroke-width="{sw}"{d}/>')
    def arrow(s,pts,color=BLUE,dash=None,sw=2):
        d=f' stroke-dasharray="{dash}"' if dash else ''
        m={BLUE:'a',ORG:'o',GREY:'g',GRN:'n'}[color]
        p='M'+' L'.join(f'{x} {y}' for x,y in pts)
        s.o.append(f'<path d="{p}" fill="none" stroke="{color}" stroke-width="{sw}"{d} marker-end="url(#{m})" stroke-linejoin="round"/>')
    def table(s,x,y,title,cols,rows,widths,hi=(),dim=(),rh=26,color=BLUE,fillc=BLUEF,blank=()):
        W=sum(widths); s.text(x,y-8,title,15,INK,700)
        s.rect(x,y,W,rh*(len(rows)+1),'#ffffff',color,6)
        s.o.append(f'<path d="M{x} {y+rh}H{x+W}" stroke="{color}" stroke-width="1.5"/>')
        s.o.append(f'<path d="M{x+1} {y+rh}V{y+7}a6 6 0 0 1 6-6H{x+W-7}a6 6 0 0 1 6 6V{y+rh}z" fill="{fillc}"/>')
        cx=x
        for c,w in zip(cols,widths): s.text(cx+10,y+18,c,13,SUB,700); cx+=w
        for i,r in enumerate(rows):
            ry=y+rh*(i+1)
            if i in hi: s.o.append(f'<rect x="{x+2}" y="{ry+2}" width="{W-4}" height="{rh-4}" rx="4" fill="{ORGF}" stroke="{ORG}" stroke-width="1.5"/>')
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
print('ok')
