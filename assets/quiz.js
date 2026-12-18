// Reusable quiz: <div class="q" data-answer="2" data-why="..."><p>Question</p><button>..</button>...</div>
// data-answer is the 0-based index of the correct button. Feedback is immediate; a wrong pick can be retried.
document.querySelectorAll('.q').forEach(q=>{
  const right=+q.dataset.answer, btns=[...q.querySelectorAll('button')];
  const fb=document.createElement('div');fb.className='fb';q.appendChild(fb);
  btns.forEach((b,i)=>b.addEventListener('click',()=>{
    btns.forEach(x=>x.classList.remove('right','wrong'));
    if(i===right){b.classList.add('right');fb.textContent='Correct. '+q.dataset.why;}
    else{b.classList.add('wrong');fb.textContent='Not quite. Re-read the section above and try again.';}
  }));
});
