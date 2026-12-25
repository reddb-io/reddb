import re,sys
L=open(sys.argv[1]).read().splitlines()
def g(l,k): return int(re.search(k+r'=(\d+)',l).group(1))
s=[l for l in L if l.startswith('start ')]; f=[l for l in L if l.startswith('refused ')]; p=[l for l in L if l.startswith('process ')]
print('processes',len(p),'total s',sum(g(l,'total_ms') for l in p)/1000)
print('waiting for a lease s',sum(g(l,'waited_ms') for l in s)/1000,'longest',max(g(l,'waited_ms') for l in s))
print('successful starts',len(s),'longest ms',sorted((g(l,'start_ms') for l in s))[-8:])
for l in sorted(s,key=lambda l:-g(l,'start_ms'))[:5]: print(' ',l)
print('refused tries',len(f),'longest ms',sorted((g(l,'after_ms') for l in f))[-8:])
for l in sorted(f,key=lambda l:-g(l,'after_ms'))[:5]: print(' ',l[:260])
for l in sorted(p,key=lambda l:-g(l,'total_ms'))[:8]: print(' ',l)
