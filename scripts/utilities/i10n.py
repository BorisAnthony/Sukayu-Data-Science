# Language settings
TRANSLATIONS = {
    'en': {
        'seasons': {
            'aut': 'Autumn',
            'win': 'Winter',
            'spr': 'Spring',
            'sum': 'Summer'
        },
        'metadata': {
            'location': 'Sukayu, Aomori, JP',
            'total_snowfall': 'Total snowfall',
            'max_snow_depth': 'Max snow depth',
            'cm': 'cm'
        },
        'markers': {
            'fst': '1st snowfall',
            'fst_subs': '1st substantial snowfall\n3 days > 5 cm/day',
            'lst_subs': 'last substantial snowfall\n3 days > 5cm/day',
            'lst': 'last snowfall',
            'fin': 'Snow depth 0',
            'max_depth': 'Max snow depth',
            'max_depth_so_far': 'Max snow depth so far'
        },
        'enso': {
            'Weak': 'Weak ',
            'Moderate': 'Moderate ',
            'Strong': 'Strong ',
            'Very Strong': 'Very Strong ',
            'El Niño': 'El Niño',
            'La Niña': 'La Niña',
            'neutral': 'ENSO Neutral'
        },
        'date_formats': {
            'm_d': '%b %d',  # Jan 01
            'm': '%b'         # Jan
        }
    },
    'ja': {
        'seasons': {
            'aut': '秋',
            'win': '冬',
            'spr': '春',
            'sum': '夏'
        },
        'metadata': {
            'location': '青森県 酸ヶ湯',
            'total_snowfall': '総降雪量',
            'max_snow_depth': '最大積雪深',
            'cm': 'cm'
        },
        'markers': {
            'fst': '初雪',
            'fst_subs': '連続降雪\n3日>5cm/日',
            'lst_subs': '連続終雪\n3日>5cm/日',
            'lst': '終雪',
            'fin': '積雪0',
            'max_depth': '最大積雪深',
            'max_depth_so_far': '現時点の最大積雪深'
        },
        'enso': {
            'Weak': '弱い',
            'Moderate': '中程度の',
            'Strong': '強い',
            'Very Strong': '非常に強い',
            'El Niño': 'エルニーニョ',
            'La Niña': 'ラニーニャ',
            'neutral': '平常'
        },
        'date_formats': {
            'm_d': '%m月%d日',  # 01月01日
            'm': '%m月'         # 01月
        }
    }
}
# ------------------------------------------------------------------------------
# Language selection
def set_language(lang='en'):
    if lang not in TRANSLATIONS:
        raise ValueError(f"Language '{lang}' not supported. Available languages: {', '.join(TRANSLATIONS.keys())}")
    return TRANSLATIONS[lang]