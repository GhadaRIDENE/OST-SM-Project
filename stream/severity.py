def severity_points(incident):
    '''Gives 0 to 100 for an incident (the dict inside IncidentBuilder).'''
    worst_part = incident['max_base_points'] * 0.5                 
    volume_part = min(20, incident['alert_count'])                 
    detectors = len(incident['sources'])
    agreement_part = min(20, max(0, detectors - 1) * 10)           
    family_part = 10 if len(incident['families']) >= 2 else 0      
    return int(round(worst_part + volume_part + agreement_part + family_part))


def severity_level(points):
    if points >= 75:
        return 'critical'
    if points >= 55:
        return 'high'
    if points >= 35:
        return 'medium'
    return 'low'