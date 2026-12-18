// Reusable code stepper. Markup:
// <div class="stepper"><pre><span data-s="1">code line</span>...</pre>
//   <div class="steps"><div data-s="1">Explanation</div>...</div></div>
// A step highlights every code span with the same data-s; other lines dim.
document.querySelectorAll('.stepper').forEach(el=>{
  const steps=[...el.querySelectorAll('.steps > div')], code=[...el.querySelectorAll('pre span')];
  const desc=document.createElement('div');desc.className='desc';
  const ctl=document.createElement('div');ctl.className='ctl';
  ctl.innerHTML='<button class="prev">Back</button><button class="next">Next step</button><span></span>';
  el.querySelector('.steps').replaceWith(desc);el.append(ctl);
  let i=0;
  const show=()=>{const s=steps[i].dataset.s;
    code.forEach(c=>c.classList.toggle('on',c.dataset.s===s));
    desc.innerHTML=steps[i].innerHTML;ctl.querySelector('span').textContent=(i+1)+' / '+steps.length;};
  ctl.querySelector('.prev').onclick=()=>{i=Math.max(0,i-1);show();};
  ctl.querySelector('.next').onclick=()=>{i=Math.min(steps.length-1,i+1);show();};
  show();
});
