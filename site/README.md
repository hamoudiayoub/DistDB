# DistDB, explained

An interactive course on how DistDB works: 19 lessons, each a step-by-step animated diagram with an
explanation beside it, plus a glossary and search. It is a static site: plain HTML, CSS and
JavaScript modules, no build step and no dependencies.

## Run it locally

ES modules need a web server (opening `index.html` as a file will not work):

```bash
python -m http.server 5180 --directory site
```

Then open http://localhost:5180.

## Deploy

- **Vercel:** import the repository, set *Root Directory* to `site`, framework preset *Other*, no
  build command.
- **Netlify:** set *Base directory* and *Publish directory* to `site`, no build command.
- **GitHub Pages:** publish the `site` folder with the official "Deploy static content to Pages"
  workflow, with `path: site`.

## Layout

```
index.html          the page shell: top bar, lesson drawer, search, lightbox
css/style.css       design tokens (light and dark), layout, diagram styles
js/app.js           routing (#/learn/<lesson>/<step>), lesson player, search, progress
js/scene.js         the diagram engine: steps add, change and remove elements, which animate
js/content.js       the module list, the glossary and the home page data
js/content/m*.js    the lessons, one file per module
assets/shots/       screenshots and benchmark charts from real runs
```

## Writing a lesson

A lesson is data. Each step says what to add, change or remove in the diagram, which elements are
active (they glow, and arrows carry moving packets), and the text beside it:

```js
{
  label: 'Prewrite',                 // the stepper's caption
  kind: 'how',                       // problem · idea · how · rule · failure · fix · proof · result · recap
  title: 'Prewrite: write the data and a lock',
  body: ['First paragraph, <b>HTML</b> allowed.', 'Second paragraph.'],
  callout: { kind: 'bug', title: 'Planted bug T7', text: '…' },
  add: [node('ld', 560, 240, 'r2 leader', { tone: 'green' }), edge('op', 'pd', 'ld', { label: 'split' })],
  update: { pd: { state: 'down' } },
  remove: ['old-edge'],
  active: ['op'],
  metrics: { state: 'prewritten' },
}
```

The diagram is 800 × 480 units. Builders (`node`, `disk`, `edge`, `tag`, `zone`, `rows`, `cells`,
`note`, `bars`) are in `js/scene.js`.
