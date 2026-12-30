/* Routes + boot */
(function (FA) {
  'use strict';
  FA.route('/', m => FA.views.home(m), 'home');
  FA.route('/level/(\\d+)', (m, id) => FA.views.lesson(m, id), 'home');
  FA.route('/level/(\\d+)/quiz', (m, id) => FA.views.quiz(m, id), 'home');
  FA.route('/lab', m => FA.views.lab(m), 'lab');
  FA.route('/lab/([a-z-]+)', (m, id) => FA.views.lab(m, id), 'lab');
  FA.route('/designer', m => FA.views.designer(m), 'designer');
  FA.route('/config', m => FA.views.config(m), 'config');
  FA.route('/cluster', m => FA.views.cluster(m), 'cluster');
  FA.route('/glossary', m => FA.views.glossary(m), 'glossary');
  FA.route('/references', m => FA.views.references(m), 'references');
  FA.route('/progress', m => FA.views.progress(m), 'progress');

  /* Small screens: the side menu is a top bar, and this button opens it */
  const side = document.querySelector('.sidebar'), btn = document.getElementById('menu-btn');
  const setMenu = open => { side.classList.toggle('open', open); btn.setAttribute('aria-expanded', open); };
  btn.addEventListener('click', () => setMenu(!side.classList.contains('open')));
  document.getElementById('nav').addEventListener('click', e => { if (e.target.closest('a')) setMenu(false); });
  window.addEventListener('hashchange', () => setMenu(false));

  FA.start();
})(window.FA);
